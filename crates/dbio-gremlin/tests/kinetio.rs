//! The kinetio API against a running Gremlin Server. Skipped unless
//! GREMLIN_URL is set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_gremlin::kinetio::{Conn, pool};
use dbio_gremlin::{Config, Error, PoolConfig, Vertex, status};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("GREMLIN_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("GREMLIN_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

#[test]
fn scripts_and_values() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        let mut r = c.submit("(1..1000).collect { it.toString() }", &()).await.unwrap();
        let mut n = 0;
        while let Some(v) = r.next().await.unwrap() {
            n += 1;
            assert_eq!(v.get::<&str>().unwrap(), n.to_string());
        }
        assert_eq!(n, 1000);
        let v: i64 = c.query_one("x + 1", &(("x", 6),)).await.unwrap();
        assert_eq!(v, 7);
        let all: Vec<i64> = c.query_all("[3, 4]", &()).await.unwrap();
        assert_eq!(all, [3, 4]);
        let mut sum = 0;
        c.for_each("[1, 2, 3]", &(), |v| {
            sum += v.get::<i64>()?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(sum, 6);

        let l = format!("k{}", std::process::id());
        c.execute("g.addV(l).property('age', 30)", &(("l", l.as_str()),)).await.unwrap();
        let mut r = c.submit("g.V().hasLabel(l)", &(("l", l.as_str()),)).await.unwrap();
        let v: Vertex = r.next_as().await.unwrap().unwrap();
        assert_eq!(v.value::<i64>("age").unwrap(), 30);
        assert_eq!(c.execute("g.V().hasLabel(l).drop()", &(("l", l.as_str()),)).await.unwrap(), 0);

        let e = c.execute("nope(", &()).await.unwrap_err();
        assert_eq!(e.code(), Some(status::SCRIPT_EVALUATION_ERROR));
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
    let addr = rest.split(['/', '?']).next().unwrap();
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:8182") }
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
        let r = kinetio::time::timeout(Duration::from_millis(100), c.query_one::<i64, _>("1", &())).await;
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
fn bytecode_and_sessions() {
    run(|u| async move {
        use dbio_gremlin::{Bytecode, P};
        let mut c = Conn::connect(&u).await.unwrap();
        let mut t = Bytecode::new();
        t.step("inject", &[&1, &5, &9]).step("is", &[&P::gt(&2)]);
        let all: Vec<i64> = c.traverse_all(&t).await.unwrap();
        assert_eq!(all, [5, 9]);
        let mut r = c.traverse(&t).await.unwrap();
        assert_eq!(r.next_as::<i64>().await.unwrap(), Some(5));
        // Let go of part-way, then a session.
        c.begin_session(true).unwrap();
        c.execute("z = 3", &()).await.unwrap();
        assert_eq!(c.query_one::<i64, _>("z * 2", &()).await.unwrap(), 6);
        assert_eq!(c.traverse_one::<i64>(t.clear().step("inject", &[&4])).await.unwrap(), 4);
        c.end_session().await.unwrap();
        assert!(c.query_one::<i64, _>("z", &()).await.is_err());
        assert!(matches!(c.rollback().await, Err(Error::Usage(_))));
        // A pooled connection let go of in a session is not lent again.
        let p = pool(&u, PoolConfig { max_size: 1, ..Default::default() }).unwrap();
        {
            let mut c = p.get().await.unwrap();
            c.begin_session(true).unwrap();
            c.execute("w = 1", &()).await.unwrap();
        }
        let mut c = p.get().await.unwrap();
        assert!(!c.in_session());
        assert!(c.query_one::<i64, _>("w", &()).await.is_err());
    });
}

#[test]
fn a_pool_per_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        for i in 0..10_i64 {
            let mut c = p.get().await.unwrap();
            let v: i64 = c.query_one("x", &(("x", i),)).await.unwrap();
            assert_eq!(v, i);
        }
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn poll_stream() {
    use dbio_gremlin::{Op, PollOptions, Value};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let l = format!("kpoll{}", std::process::id());
        let add = "g.addV(l).property('seq', s).property('gone', d)";
        for i in 0..5i64 {
            c.execute(add, &(("l", l.as_str()), ("s", i), ("d", i == 3))).await.unwrap();
        }
        let mut o = PollOptions::vertices(&l, "seq");
        o.deleted("gone").from_beginning().batch(2).interval(Duration::from_millis(20));
        let mut s = c.poll_stream(&o).await.unwrap();
        for i in 0..5i64 {
            let ch = s.next().await.unwrap();
            assert_eq!(ch.op(), if i == 3 { Op::Delete } else { Op::Insert });
            let Value::Vertex(v) = ch.element() else { panic!() };
            assert_eq!(v.value::<i64>("seq").unwrap(), i);
        }
        assert!(s.next_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        s.conn().execute(add, &(("l", l.as_str()), ("s", 7i64), ("d", false))).await.unwrap();
        let ch = s.next_timeout(Duration::from_secs(5)).await.unwrap().unwrap();
        assert!(ch.position().to_string().starts_with("[7,"));
        let mut c = s.into_conn();
        c.execute("g.V().hasLabel(l).drop()", &(("l", l.as_str()),)).await.unwrap();
    });
}
