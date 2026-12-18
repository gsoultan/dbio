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
