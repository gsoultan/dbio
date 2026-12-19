//! A fake server whose replies are broken: truncated, flipped, padded,
//! oversized counts, deep nesting, records of the wrong width, at the
//! handshake and after it. Whatever it sends, the driver must return (an
//! error or a value) and never panic or hang. Needs no database.

use dbio_neo4j::{
    Config, Conn, Date, DateTime, Duration, List, LocalDateTime, LocalTime, Map, Node, Path, Point2D, Point3D,
    Relationship, Row, Time, Value, ZonedDateTime,
};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::{Duration as StdDuration, Instant};

/// xorshift64*, seeded, so a failure can be replayed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

fn mutate(rng: &mut Rng, mut v: Vec<u8>) -> Vec<u8> {
    for _ in 0..1 + rng.below(4) {
        if v.is_empty() {
            break;
        }
        let at = rng.below(v.len());
        match rng.below(7) {
            0 => v[at] ^= 1 << rng.below(8),
            1 => v[at] = rng.next() as u8,
            2 => v.truncate(at),
            3 => {
                let junk: Vec<u8> = (0..rng.below(16)).map(|_| rng.next() as u8).collect();
                v.splice(at..at, junk);
            }
            4 => {
                // A size or count made huge, small or zero.
                let n = [0u32, 1, 2, 4, 0x7fff_ffff, 0xffff_ffff, 1 << 24, 0xffff][rng.below(8)];
                let at = at.min(v.len().saturating_sub(4));
                if v.len() >= 4 {
                    v[at..at + 4].copy_from_slice(&n.to_be_bytes());
                }
            }
            5 => {
                let end = (at + rng.below(32)).min(v.len());
                v.drain(at..end);
            }
            _ => {
                // A marker swapped for a random one.
                v[at] = [0xC0, 0xC1, 0xC8, 0xCB, 0xD0, 0xD2, 0xD6, 0xD8, 0xDA, 0xB3, 0xBF, 0x9F, 0xAF][rng.below(13)];
            }
        }
    }
    v
}

/// One message, chunked.
fn msg(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for c in body.chunks(0xFFFF) {
        out.extend_from_slice(&(c.len() as u16).to_be_bytes());
        out.extend_from_slice(c);
    }
    out.extend_from_slice(&[0, 0]);
    out
}

fn s(out: &mut Vec<u8>, v: &str) {
    assert!(v.len() < 16);
    out.push(0x80 | v.len() as u8);
    out.extend_from_slice(v.as_bytes());
}

/// SUCCESS for HELLO and for LOGON.
fn login() -> Vec<u8> {
    let mut hello = vec![0xB1, 0x70, 0xA1];
    s(&mut hello, "server");
    s(&mut hello, "Neo4j/5.26.0");
    let mut out = msg(&hello);
    out.extend(msg(&[0xB1, 0x70, 0xA0]));
    out
}

/// RUN's reply, records of every kind of value, and PULL's summary.
fn result() -> Vec<u8> {
    let mut run = vec![0xB1, 0x70, 0xA2];
    s(&mut run, "fields");
    run.push(0x93);
    s(&mut run, "a");
    s(&mut run, "b");
    s(&mut run, "c");
    s(&mut run, "t_first");
    run.push(0x05);
    let mut out = msg(&run);
    let values: Vec<Vec<u8>> = vec![
        // Node: id, labels, props, element id.
        {
            let mut v = vec![0xB4, 0x4E, 0x01, 0x91];
            s(&mut v, "L");
            v.push(0xA2);
            s(&mut v, "k");
            v.extend([0xC9, 0x01, 0x00]);
            s(&mut v, "f");
            v.extend([0xC1, 0x3F, 0xF8, 0, 0, 0, 0, 0, 0]);
            s(&mut v, "4:x:1");
            v
        },
        // Relationship.
        {
            let mut v = vec![0xB8, 0x52, 0x01, 0x02, 0x03];
            s(&mut v, "KNOWS");
            v.push(0xA0);
            s(&mut v, "5:x:1");
            s(&mut v, "4:x:2");
            s(&mut v, "4:x:3");
            v
        },
        // Path: nodes, unbound relationships, indices.
        {
            let mut v = vec![0xB3, 0x50, 0x92, 0xB4, 0x4E, 0x01, 0x90, 0xA0, 0x80, 0xB4, 0x4E, 0x02, 0x90, 0xA0, 0x80];
            v.extend([0x91, 0xB4, 0x72, 0x07]);
            s(&mut v, "R");
            v.extend([0xA0, 0x80, 0x92, 0x01, 0x01]);
            v
        },
        // Temporal and spatial.
        vec![0xB1, 0x44, 0xC9, 0x4D, 0x2B],
        vec![0xB3, 0x49, 0xCA, 0x65, 0x95, 0x00, 0x00, 0x05, 0xC9, 0x1C, 0x20],
        {
            let mut v = vec![0xB3, 0x69, 0xCA, 0x65, 0x95, 0x00, 0x00, 0x00];
            s(&mut v, "Europe/Paris");
            v
        },
        vec![0xB2, 0x64, 0xCA, 0x65, 0x95, 0x00, 0x00, 0x00],
        vec![0xB1, 0x74, 0xCA, 0x00, 0x10, 0x00, 0x00],
        vec![0xB2, 0x54, 0xCA, 0x00, 0x10, 0x00, 0x00, 0xC9, 0x0E, 0x10],
        vec![0xB4, 0x45, 0x0E, 0x03, 0xC9, 0x10, 0x00, 0x07],
        vec![0xB3, 0x58, 0xC9, 0x1C, 0x23, 0xC1, 0x3F, 0xF8, 0, 0, 0, 0, 0, 0, 0xC1, 0x40, 0x04, 0, 0, 0, 0, 0, 0],
        vec![
            0xB4, 0x59, 0xC9, 0x13, 0x73, 0xC1, 0, 0, 0, 0, 0, 0, 0, 0, 0xC1, 0, 0, 0, 0, 0, 0, 0, 0, 0xC1, 0, 0, 0, 0,
            0, 0, 0, 0,
        ],
        // Collections, bytes, strings, nested.
        vec![0x93, 0x01, 0xC0, 0x92, 0xC3, 0xC2],
        vec![0xCC, 0x03, 0x00, 0x01, 0xFF],
        vec![0xD0, 0x03, b'a', b'b', b'c'],
        vec![0xA1, 0x81, b'k', 0x91, 0xA1, 0x81, b'j', 0x91, 0x01],
        vec![0xCB, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF],
    ];
    for (i, v) in values.iter().enumerate() {
        let mut rec = vec![0xB1, 0x71, 0x93];
        rec.extend(v);
        rec.extend(&values[(i + 1) % values.len()]);
        rec.extend(&values[(i + 5) % values.len()]);
        out.extend(msg(&rec));
    }
    let mut end = vec![0xB1, 0x70, 0xA3];
    s(&mut end, "type");
    s(&mut end, "rw");
    s(&mut end, "bookmark");
    s(&mut end, "FB:abc");
    s(&mut end, "stats");
    end.push(0xA2);
    s(&mut end, "nodes-created");
    end.push(0x02);
    s(&mut end, "contains-updat");
    end.push(0xC3);
    out.extend(msg(&end));
    out
}

/// A server that answers the handshake with `version`, then sends `script`
/// and reads what comes until the client goes.
fn serve(version: [u8; 4], script: Vec<u8>) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut sock, _)) = l.accept() else { return };
        sock.set_read_timeout(Some(StdDuration::from_secs(5))).unwrap();
        let mut hs = [0u8; 20];
        if sock.read_exact(&mut hs).is_err() {
            return;
        }
        let _ = sock.write_all(&version);
        let _ = sock.write_all(&script);
        // Nothing more will come: the client sees the end at once.
        let _ = sock.shutdown(std::net::Shutdown::Write);
        let mut sink = [0u8; 4096];
        while let Ok(1..) = sock.read(&mut sink) {}
    });
    port
}

fn config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .user("neo4j", "x")
        .connect_timeout(Some(StdDuration::from_secs(2)))
        .io_timeout(Some(StdDuration::from_secs(2)));
    cfg
}

/// Reads every value of a record as every type, and formats it.
fn poke(r: &Row<'_>) {
    let _ = format!("{r:?}");
    for i in 0..r.len() + 1 {
        let _ = r.get::<Value, _>(i).map(|v| format!("{v:?}"));
        let _ = r.get::<i64, _>(i);
        let _ = r.get::<i8, _>(i);
        let _ = r.get::<u64, _>(i);
        let _ = r.get::<f64, _>(i);
        let _ = r.get::<bool, _>(i);
        let _ = r.get::<&str, _>(i);
        let _ = r.get::<String, _>(i);
        let _ = r.get::<Vec<u8>, _>(i);
        let _ = r.get::<Vec<i64>, _>(i);
        let _ = r.get::<Vec<Value>, _>(i);
        let _ = r.get::<HashMap<String, Value>, _>(i);
        let _ = r.get::<Option<String>, _>(i);
        if let Ok(n) = r.get::<Node, _>(i) {
            let _ = n.labels().count();
            let _ = n.get::<i64>("k");
            let _ = n.has_label("L");
        }
        if let Ok(rel) = r.get::<Relationship, _>(i) {
            let _ = rel.get::<i64>("k");
        }
        if let Ok(p) = r.get::<Path, _>(i) {
            let _ = p.nodes().count();
            let _ = p.relationships().count();
            let _ = p.indices().count();
        }
        if let Ok(m) = r.get::<Map, _>(i) {
            for e in m.iter() {
                let _ = e.map(|(k, v)| format!("{k}{v:?}"));
            }
        }
        if let Ok(l) = r.get::<List, _>(i) {
            for e in l.iter() {
                let _ = e.map(|v| format!("{v:?}"));
            }
        }
        let _ = r.get::<Date, _>(i).map(|d| (d.ymd(), d.to_string()));
        let _ = r.get::<DateTime, _>(i).map(|d| d.to_system_time());
        let _ = r.get::<ZonedDateTime, _>(i);
        let _ = r.get::<LocalDateTime, _>(i);
        let _ = r.get::<LocalTime, _>(i);
        let _ = r.get::<Time, _>(i);
        let _ = r.get::<Duration, _>(i);
        let _ = r.get::<StdDuration, _>(i);
        let _ = r.get::<std::time::SystemTime, _>(i);
        let _ = r.get::<Point2D, _>(i);
        let _ = r.get::<Point3D, _>(i);
    }
}

/// Connects, runs a query, reads it all, and goes on with the connection.
fn exercise(port: u16) {
    let Ok(mut c) = Conn::connect_config(&config(port)) else { return };
    if let Ok(mut rows) = c.query("RETURN 1", &()) {
        let _ = rows.columns().iter().count();
        while let Ok(Some(r)) = rows.next() {
            poke(&r);
        }
    }
    let _ = c.execute("RETURN 1", &());
    let _ = c.ping();
    let _ = c.check_conn();
}

#[test]
fn the_unbroken_script_reads() {
    let mut script = login();
    script.extend(result());
    let port = serve([0, 0, 4, 5], script);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    assert_eq!(c.server_agent(), "Neo4j/5.26.0");
    let mut rows = c.query("RETURN 1", &()).unwrap();
    let mut n = 0;
    while let Some(r) = rows.next().unwrap() {
        poke(&r);
        n += 1;
    }
    assert_eq!(n, 17);
    let s = rows.finish().unwrap();
    assert_eq!(s.nodes_created, 2);
    assert_eq!(c.last_bookmark(), "FB:abc");
}

#[test]
fn broken_results_are_refused() {
    let mut rng = Rng(0x5eed_1234_abcd_0001);
    let start = Instant::now();
    let good = result();
    for _ in 0..400 {
        let mut script = login();
        script.extend(mutate(&mut rng, good.clone()));
        exercise(serve([0, 0, 4, 5], script));
    }
    assert!(start.elapsed() < StdDuration::from_secs(120));
}

#[test]
fn every_truncation_is_refused() {
    let mut full = login();
    full.extend(result());
    for cut in (0..full.len()).step_by(3) {
        exercise(serve([0, 0, 4, 5], full[..cut].to_vec()));
    }
}

#[test]
fn broken_logins_are_refused() {
    let mut rng = Rng(0x0bad_cafe_0000_0042);
    for _ in 0..150 {
        let script = mutate(&mut rng, login());
        exercise(serve([0, 0, 4, 5], script));
    }
    // Versions not offered, or none.
    for v in [[0, 0, 0, 0], [0, 0, 9, 9], [0, 0, 3, 4], [0x48, 0x54, 0x54, 0x50]] {
        let e = Conn::connect_config(&config(serve(v, login()))).unwrap_err();
        assert!(matches!(e, dbio_neo4j::Error::Protocol(_)), "{e:?}");
    }
    // Bolt 4.4: auth in HELLO, no LOGON.
    let mut hello = vec![0xB1, 0x70, 0xA0];
    hello.truncate(3);
    let mut script = msg(&hello);
    script.extend(result());
    exercise(serve([0, 0, 4, 4], script));
}

#[test]
fn hostile_sizes_are_refused() {
    // Nesting far past the limit, counts past the bytes, a chunk past the
    // message limit, and keep-alives between messages.
    let deep: Vec<u8> = std::iter::repeat_n(0x91, 10_000).chain([0x01]).collect();
    let mut huge_count = vec![0xD6, 0x7F, 0xFF, 0xFF, 0xFF];
    huge_count.extend([0x01; 8]);
    let huge_map = vec![0xDA, 0xFF, 0xFF, 0xFF, 0xFF, 0x81, b'a', 0x01];
    let huge_str = vec![0xD2, 0x7F, 0xFF, 0xFF, 0xFF, b'a'];
    for v in [deep, huge_count, huge_map, huge_str] {
        let mut script = login();
        let mut run = vec![0xB1, 0x70, 0xA1];
        s(&mut run, "fields");
        run.extend([0x91, 0x81, b'a']);
        script.extend(msg(&run));
        let mut rec = vec![0xB1, 0x71, 0x91];
        rec.extend(&v);
        script.extend([0, 0, 0, 0]);
        script.extend(msg(&rec));
        exercise(serve([0, 0, 4, 5], script));
    }
    // A record with more values than fields, and one with fewer.
    for n in [0x90, 0x92] {
        let mut script = login();
        let mut run = vec![0xB1, 0x70, 0xA1];
        s(&mut run, "fields");
        run.extend([0x91, 0x81, b'a']);
        script.extend(msg(&run));
        script.extend(msg(&[0xB1, 0x71, n, 0x01, 0x02]));
        let port = serve([0, 0, 4, 5], script);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let mut rows = c.query("RETURN 1", &()).unwrap();
        assert!(rows.next().is_err());
        assert!(c.is_closed());
    }
    // An endless chunk stream.
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut sock, _)) = l.accept() else { return };
        let mut hs = [0u8; 20];
        let _ = sock.read_exact(&mut hs);
        let _ = sock.write_all(&[0, 0, 4, 5]);
        let chunk = [0xFFu8; 0x10001];
        let mut chunk = chunk.to_vec();
        chunk[0] = 0xFF;
        chunk[1] = 0xFF;
        for _ in 0..5000 {
            if sock.write_all(&chunk).is_err() {
                return;
            }
        }
    });
    let start = Instant::now();
    let mut cfg = config(port);
    cfg.io_timeout(Some(StdDuration::from_secs(10)));
    assert!(Conn::connect_config(&cfg).is_err());
    assert!(start.elapsed() < StdDuration::from_secs(10));
}

#[test]
fn a_silent_server_times_out() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut sock, _)) = l.accept() else { return };
        let mut hs = [0u8; 20];
        let _ = sock.read_exact(&mut hs);
        let _ = sock.write_all(&[0, 0, 4, 5]);
        std::thread::sleep(StdDuration::from_secs(5));
    });
    let start = Instant::now();
    let mut cfg = config(port);
    cfg.connect_timeout(Some(StdDuration::from_millis(300)));
    assert!(Conn::connect_config(&cfg).is_err());
    assert!(start.elapsed() < StdDuration::from_secs(3));
}

/// A ROUTE reply, then a result whose summary carries GQL statuses, an old
/// style notification and a profile.
fn routed_summary() -> Vec<u8> {
    let mut rt = vec![0xB1, 0x70, 0xA1];
    s(&mut rt, "rt");
    rt.push(0xA3);
    s(&mut rt, "ttl");
    rt.push(0x7F);
    s(&mut rt, "db");
    s(&mut rt, "neo4j");
    s(&mut rt, "servers");
    rt.push(0x93);
    for role in ["WRITE", "READ", "ROUTE"] {
        rt.push(0xA2);
        s(&mut rt, "addresses");
        rt.push(0x91);
        s(&mut rt, "h:7687");
        s(&mut rt, "role");
        s(&mut rt, role);
    }
    let mut out = msg(&rt);
    let mut run = vec![0xB1, 0x70, 0xA1];
    s(&mut run, "fields");
    run.push(0x91);
    s(&mut run, "n");
    out.extend(msg(&run));
    out.extend(msg(&[0xB1, 0x71, 0x91, 0x01]));
    let mut end = vec![0xB1, 0x70, 0xA3];
    s(&mut end, "statuses");
    end.push(0x92);
    end.push(0xA1);
    s(&mut end, "gql_status");
    s(&mut end, "00000");
    end.push(0xA3);
    s(&mut end, "neo4j_code");
    s(&mut end, "Neo.X.Y.Z");
    s(&mut end, "gql_status");
    s(&mut end, "03N90");
    end.push(0xD0);
    end.push(17);
    end.extend_from_slice(b"diagnostic_record");
    end.push(0xA2);
    s(&mut end, "_severity");
    s(&mut end, "WARNING");
    s(&mut end, "_position");
    end.push(0xA1);
    s(&mut end, "line");
    end.push(0x02);
    s(&mut end, "notifications");
    end.push(0x91);
    end.push(0xA2);
    s(&mut end, "code");
    s(&mut end, "Neo.Old");
    s(&mut end, "category");
    s(&mut end, "HINT");
    s(&mut end, "profile");
    end.push(0xA4);
    s(&mut end, "operatorType");
    s(&mut end, "Top");
    s(&mut end, "rows");
    end.push(0x03);
    s(&mut end, "args");
    end.push(0xA1);
    s(&mut end, "l");
    end.extend([0x92, 0x01]);
    s(&mut end, "x");
    s(&mut end, "children");
    end.push(0x91);
    end.push(0xA1);
    s(&mut end, "operatorType");
    s(&mut end, "Leaf");
    out.extend(msg(&end));
    out
}

fn exercise_routed(port: u16) {
    let Ok(mut c) = Conn::connect_config(&config(port)) else { return };
    let _ = c.route("").map(|t| format!("{t:?}"));
    if let Ok(rows) = c.query("RETURN 1", &()) {
        let _ = rows.finish();
    }
    let _ = format!("{:?} {:?}", c.notifications(), c.plan());
    let _ = c.ping();
}

#[test]
fn routes_notifications_and_plans_read_and_break_safely() {
    let mut script = login();
    script.extend(routed_summary());
    let mut c = Conn::connect_config(&config(serve([0, 0, 8, 5], script))).unwrap();
    let t = c.route("").unwrap();
    assert_eq!((t.writers.len(), t.readers.len(), t.routers.len(), t.database.as_str()), (1, 1, 1, "neo4j"));
    assert_eq!(t.ttl, StdDuration::from_secs(127));
    c.query("RETURN 1", &()).unwrap().finish().unwrap();
    let n = c.notifications();
    assert_eq!(n.len(), 2, "{n:?}");
    assert_eq!((n[0].code.as_str(), n[0].severity.as_str()), ("Neo.X.Y.Z", "WARNING"));
    assert_eq!(n[0].position.map(|p| p.line), Some(2));
    assert_eq!(n[1].classification, "HINT");
    let p = c.plan().unwrap();
    assert_eq!((p.operator.as_str(), p.children.len()), ("Top", 1));
    assert_eq!(p.profile.map(|p| p.rows), Some(3));

    let mut rng = Rng(0x7a7a_0000_1111_2222);
    let good = routed_summary();
    for _ in 0..400 {
        let mut script = login();
        script.extend(mutate(&mut rng, good.clone()));
        exercise_routed(serve([0, 0, 8, 5], script));
    }
}
