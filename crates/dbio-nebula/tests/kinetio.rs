//! The kinetio API against a running graph service. Skipped unless
//! NEBULA_URL is set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_nebula::kinetio::{Conn, pool};
use dbio_nebula::{Config, Error, PoolConfig, Vertex, code};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("NEBULA_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("NEBULA_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

#[test]
fn statements_and_values() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        assert_eq!(c.space(), "dbio_test");
        let rs = c.execute("UNWIND range(1, 1000) AS i RETURN i, toString(i) AS s", &()).await.unwrap();
        assert_eq!(rs.len(), 1000);
        let mut n = 0;
        for r in rs.rows() {
            n += 1;
            assert_eq!(r.get::<i64, _>(0).unwrap(), n);
            assert_eq!(r.get::<&str, _>("s").unwrap(), n.to_string());
        }
        let v: i64 = c.query_scalar("YIELD $v + 1", &(("v", 6),)).await.unwrap();
        assert_eq!(v, 7);
        let rows: Vec<(i64,)> = c.query_all("UNWIND [3, 4] AS i RETURN i", &()).await.unwrap();
        assert_eq!(rows, [(3,), (4,)]);
        let mut sum = 0;
        c.for_each("UNWIND [1, 2, 3] AS i RETURN i", &(), |r| {
            sum += r.get::<i64, _>(0)?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(sum, 6);

        let id = format!("k{}", std::process::id());
        let ins = format!("INSERT VERTEX person(name, age) VALUES '{id}':('Kay', 30)");
        // The schema may still be on its way to the storage service.
        let start = std::time::Instant::now();
        while let Err(e) = c.execute(&ins, &()).await {
            assert!(start.elapsed() < Duration::from_secs(60), "{e}");
            kinetio::time::sleep(Duration::from_millis(500)).await;
        }
        let rs = c.execute("MATCH (v) WHERE id(v) == $id RETURN v", &(("id", id.as_str()),)).await.unwrap();
        let v: Vertex = rs.row(0).unwrap().get(0).unwrap();
        assert_eq!(v.tag("person").unwrap().unwrap().props.get::<i64>("age").unwrap(), 30);
        c.execute(&format!("DELETE VERTEX '{id}'"), &()).await.unwrap();

        let e = c.execute("YIELD nope(", &()).await.unwrap_err();
        assert_eq!(e.code(), Some(code::SYNTAX_ERROR));
        c.ping().await.unwrap();
        c.close().await.unwrap();
    });
}

/// A proxy that can stop passing the server's bytes on.
fn silent_proxy(target: &str) -> (u16, std::sync::Arc<std::sync::atomic::AtomicBool>) {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let mute = std::sync::Arc::new(AtomicBool::new(false));
    let (target, m) = (target.to_string(), mute.clone());
    std::thread::spawn(move || {
        let Ok((client, _)) = l.accept() else { return };
        let server = TcpStream::connect(target).unwrap();
        let (mut c2, mut s2) = (client.try_clone().unwrap(), server.try_clone().unwrap());
        std::thread::spawn(move || {
            let mut b = [0u8; 65536];
            while let Ok(n @ 1..) = c2.read(&mut b) {
                if s2.write_all(&b[..n]).is_err() {
                    break;
                }
            }
        });
        let (mut client, mut server) = (client, server);
        let mut b = [0u8; 65536];
        while let Ok(n @ 1..) = server.read(&mut b) {
            if !m.load(Ordering::SeqCst) && client.write_all(&b[..n]).is_err() {
                break;
            }
        }
    });
    (port, mute)
}

fn host_port(u: &str) -> String {
    let rest = u.split_once("://").map_or(u, |x| x.1);
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let addr = rest.split(['/', '?', ',']).next().unwrap();
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:9669") }
}

#[test]
fn a_cancelled_future_closes_its_connection() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.ping().await.unwrap();
        // The server's reply never comes; a timeout drops the future while
        // it waits.
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = kinetio::time::timeout(Duration::from_millis(100), c.ping()).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        assert!(matches!(c.ping().await, Err(Error::Closed)));
    });
}

#[test]
fn a_silent_server_hits_the_io_timeout() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port).io_timeout(Some(Duration::from_millis(200)));
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let start = std::time::Instant::now();
        let e = c.ping().await.unwrap_err();
        assert!(matches!(e, Error::Io(_)), "{e}");
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(c.is_closed());
    });
}

#[test]
fn a_pool_per_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        for i in 0..10_i64 {
            let mut c = p.get().await.unwrap();
            let v: i64 = c.query_scalar("YIELD $i", &(("i", i),)).await.unwrap();
            assert_eq!(v, i);
        }
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn json_plans_meta_and_scans() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        assert!(c.execute_json("YIELD 1 AS one", &()).await.unwrap().contains("\"one\""));
        let rs = c.execute("EXPLAIN YIELD 1", &()).await.unwrap();
        assert!(!rs.plan().unwrap().unwrap().nodes.is_empty());
        let mut cfg: Config = u.parse().unwrap();
        cfg.client_version(Some("3.0.0"));
        Conn::connect_config(&cfg).await.unwrap().ping().await.unwrap();
        let Some(meta) = std::env::var("NEBULA_META_URL").ok().filter(|u| !u.is_empty()) else { return };
        c.execute("CREATE TAG IF NOT EXISTS person(name string, age int)", &()).await.unwrap();
        let start = std::time::Instant::now();
        while c.execute("INSERT VERTEX person(name, age) VALUES 'kscan':('k', 1)", &()).await.is_err() {
            assert!(start.elapsed() < Duration::from_secs(60));
            kinetio::time::sleep(Duration::from_millis(500)).await;
        }
        let mut m = dbio_nebula::kinetio::Meta::connect(&meta).await.unwrap();
        let space = m.space("dbio_test").await.unwrap();
        assert!(m.tags(space.id).await.unwrap().iter().any(|t| t.name == "person"));
        let mut s = m.scan_vertices("dbio_test", "person", dbio_nebula::ScanOptions::new()).await.unwrap();
        let mut found = false;
        while let Some(page) = s.next().await.unwrap() {
            found |= page.rows().any(|r| r.get::<&str, _>(0).unwrap() == "kscan");
        }
        assert!(found);
    });
}

#[test]
fn poll_stream() {
    run(|u| async move {
        // The tag and its index, made and ready, by the blocking API.
        let mut b = dbio_nebula::Conn::connect(&u).unwrap();
        b.execute("CREATE TAG IF NOT EXISTS pollev(run string, seq int, k string, gone bool)", &()).unwrap();
        b.execute("CREATE TAG INDEX IF NOT EXISTS pollev_seq ON pollev(seq)", &()).unwrap();
        let run = format!("k{}", std::process::id());
        let start = std::time::Instant::now();
        while b.execute("REBUILD TAG INDEX pollev_seq", &()).is_err()
            || b.execute("MATCH (v:pollev) RETURN v LIMIT 1", &()).is_err()
        {
            assert!(start.elapsed() < std::time::Duration::from_secs(90));
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        let mut o = dbio_nebula::PollOptions::vertices("pollev", "seq");
        let filter = format!("v.pollev.run == \"{run}\"");
        o.filter(&filter).interval(std::time::Duration::from_millis(10));
        let mut s = Conn::connect(&u).await.unwrap().poll_stream(&o).await.unwrap();
        assert!(s.next_timeout(std::time::Duration::from_millis(50)).await.unwrap().is_none());
        let mut c = Conn::connect(&u).await.unwrap();
        for i in 0..3 {
            c.execute(
                &format!("INSERT VERTEX pollev(run, seq, k, gone) VALUES '{run}{i}':('{run}', {i}, 'k', false)"),
                &(),
            )
            .await
            .unwrap();
        }
        for i in 0..3 {
            let ch = s.next_timeout(std::time::Duration::from_secs(5)).await.unwrap().unwrap();
            assert_eq!(ch.position().to_string(), format!("[{i},\"{run}{i}\"]"));
        }
        drop(s.next());
        assert!(s.next_timeout(std::time::Duration::from_millis(30)).await.unwrap().is_none());
    });
}

/// The server lets a client have 300 sessions by default and keeps one for
/// hours after its connection is gone: statements given up part-way must not
/// use them up.
#[test]
fn abandoned_statements_do_not_use_up_the_sessions() {
    run(|u| async move {
        let cfg: Config = u.parse().unwrap();
        for i in 0..320 {
            let mut c = Conn::connect_config(&cfg).await.unwrap_or_else(|e| panic!("after {i}: {e}"));
            assert!(dbio_core::transport::poll_once(c.ping()).is_none());
            assert!(c.is_closed());
        }
    });
}
