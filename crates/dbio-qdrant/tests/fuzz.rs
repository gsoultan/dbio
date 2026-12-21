//! Broken and hostile responses: truncated, corrupted and oversized at
//! every point, in the HTTP/2 frames, the HPACK headers and the protobuf
//! messages. The client must return an error or a result, never panic and
//! never hang. A fake server answers each call from a script.

use dbio_qdrant::{
    AliasChange, CollectionConfig, Condition, Config, Conn, Filter, Fusion, GroupKey, Input, Point, PointId, Prefetch,
    Query, QueryKind, Search, Value, ValueRef, VectorParams,
};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// ---- protobuf, by hand ------------------------------------------------------------

fn varint(b: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        b.push(v as u8 | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}

fn uint(b: &mut Vec<u8>, f: u32, v: u64) {
    varint(b, u64::from(f << 3));
    varint(b, v);
}

fn bytes(b: &mut Vec<u8>, f: u32, v: &[u8]) {
    varint(b, u64::from(f << 3 | 2));
    varint(b, v.len() as u64);
    b.extend_from_slice(v);
}

fn float(b: &mut Vec<u8>, f: u32, v: f32) {
    varint(b, u64::from(f << 3 | 5));
    b.extend_from_slice(&v.to_le_bytes());
}

fn msg(f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut b = Vec::new();
    f(&mut b);
    b
}

/// A payload entry `key: value`, the value a `qdrant.Value`'s fields.
fn entry(key: &str, value: Vec<u8>) -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, key.as_bytes());
        bytes(b, 2, &value);
    })
}

/// A point: id `n`, a payload, a dense vector at field `vf`, and a score
/// at field `sf` (0 for none).
fn point(n: u64, vf: u32, sf: u32) -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &msg(|b| uint(b, 1, n)));
        bytes(b, 2, &entry("t", msg(|b| bytes(b, 4, "ré\"".as_bytes()))));
        bytes(b, 2, &entry("n", msg(|b| uint(b, 3, 3))));
        let list = msg(|b| {
            bytes(b, 1, &msg(|b| uint(b, 5, 1)));
            bytes(b, 1, &msg(|b| bytes(b, 6, &msg(|b| bytes(b, 1, &entry("q", msg(|b| uint(b, 1, 0))))))));
        });
        bytes(b, 2, &entry("l", msg(|b| bytes(b, 7, &list))));
        let dense = msg(|b| bytes(b, 1, &[0.5f32, 0.25].iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<_>>()));
        let named = msg(|b| {
            bytes(
                b,
                1,
                &msg(|b| {
                    bytes(b, 1, b"s");
                    bytes(
                        b,
                        2,
                        &msg(|b| {
                            bytes(
                                b,
                                102,
                                &msg(|b| {
                                    bytes(b, 1, &1.0f32.to_le_bytes());
                                    bytes(b, 2, &[7]);
                                }),
                            )
                        }),
                    );
                }),
            )
        });
        bytes(
            b,
            vf,
            &msg(|b| {
                bytes(b, 1, &msg(|b| bytes(b, 101, &dense)));
                bytes(b, 2, &named);
            }),
        );
        if sf != 0 {
            float(b, sf, 0.75);
        }
    })
}

fn health() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, b"qdrant");
        bytes(b, 2, b"1.13.6");
    })
}

fn search_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &point(1, 6, 3));
        bytes(b, 1, &point(2, 6, 3));
    })
}

fn scroll_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &msg(|b| bytes(b, 2, b"5c56c793-69f3-4fbf-87e6-c4bf54c28c26")));
        bytes(b, 2, &point(1, 4, 0));
    })
}

fn count_reply() -> Vec<u8> {
    msg(|b| bytes(b, 1, &msg(|b| uint(b, 1, 42))))
}

fn update_reply() -> Vec<u8> {
    msg(|b| {
        bytes(
            b,
            1,
            &msg(|b| {
                uint(b, 1, 9);
                uint(b, 2, 2);
            }),
        )
    })
}

fn list_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &msg(|b| bytes(b, 1, b"a")));
        bytes(b, 1, &msg(|b| bytes(b, 1, b"b")));
    })
}

fn info_reply() -> Vec<u8> {
    msg(|b| {
        bytes(
            b,
            1,
            &msg(|b| {
                uint(b, 1, 1);
                uint(b, 4, 2);
                uint(b, 9, 100);
            }),
        )
    })
}

fn batch_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &msg(|b| bytes(b, 1, &point(1, 6, 3))));
        bytes(
            b,
            1,
            &msg(|b| {
                bytes(b, 1, &point(2, 6, 3));
                bytes(b, 1, &point(3, 6, 3));
            }),
        );
    })
}

fn groups_reply() -> Vec<u8> {
    msg(|b| {
        bytes(
            b,
            1,
            &msg(|b| {
                bytes(
                    b,
                    1,
                    &msg(|b| {
                        bytes(b, 1, &msg(|b| bytes(b, 3, b"a")));
                        bytes(b, 2, &point(1, 6, 3));
                        bytes(b, 2, &point(2, 6, 3));
                    }),
                );
                bytes(
                    b,
                    1,
                    &msg(|b| {
                        bytes(b, 1, &msg(|b| uint(b, 2, 7)));
                        bytes(b, 2, &point(3, 6, 3));
                    }),
                );
            }),
        )
    })
}

fn aliases_reply() -> Vec<u8> {
    msg(|b| {
        bytes(
            b,
            1,
            &msg(|b| {
                bytes(b, 1, b"x");
                bytes(b, 2, b"a");
            }),
        );
        bytes(
            b,
            1,
            &msg(|b| {
                bytes(b, 1, b"y");
                bytes(b, 2, b"b");
            }),
        );
    })
}

// ---- HTTP/2 frames, by hand --------------------------------------------------------

fn frame(kind: u8, flags: u8, id: u32, payload: &[u8]) -> Vec<u8> {
    let n = payload.len() as u32;
    let mut f = vec![(n >> 16) as u8, (n >> 8) as u8, n as u8, kind, flags];
    f.extend_from_slice(&id.to_be_bytes());
    f.extend_from_slice(payload);
    f
}

/// A header field with a new name, without indexing.
fn field(name: &str, value: &str) -> Vec<u8> {
    let mut b = vec![0, name.len() as u8];
    b.extend_from_slice(name.as_bytes());
    b.push(value.len() as u8);
    b.extend_from_slice(value.as_bytes());
    b
}

/// A whole answer on stream `id`: headers (`:status 200`, Huffman-coded
/// `application/grpc`), the message in DATA frames of `chunk` bytes, and
/// trailers.
fn answer(id: u32, m: &[u8], chunk: usize) -> Vec<u8> {
    answer_flagged(id, m, chunk, 0)
}

/// An answer whose message has the compressed flag `flag`.
fn answer_flagged(id: u32, m: &[u8], chunk: usize, flag: u8) -> Vec<u8> {
    let mut head = vec![0x88, 0x5f, 0x8b, 0x1d, 0x75, 0xd0, 0x62, 0x0d, 0x26, 0x3d, 0x4c, 0x74, 0x41, 0xea];
    head.extend_from_slice(&[0x20]);
    let mut r = frame(1, 4, id, &head);
    let mut body = vec![flag];
    body.extend_from_slice(&(m.len() as u32).to_be_bytes());
    body.extend_from_slice(m);
    for (i, c) in body.chunks(chunk).enumerate() {
        // Every other frame padded.
        if i % 2 == 1 {
            let mut p = vec![3];
            p.extend_from_slice(c);
            p.extend_from_slice(&[0, 0, 0]);
            r.extend(frame(0, 8, id, &p));
        } else {
            r.extend(frame(0, 0, id, c));
        }
    }
    // Trailers in a HEADERS and a CONTINUATION.
    let t = field("grpc-status", "0");
    r.extend(frame(1, 1, id, &t[..5]));
    r.extend(frame(9, 4, id, &t[5..]));
    r
}

/// A trailers-only answer with a status and message.
fn status(id: u32, code: u32, message: &str) -> Vec<u8> {
    let mut h = vec![0x88];
    h.extend(field("grpc-status", &code.to_string()));
    h.extend(field("grpc-message", message));
    frame(1, 5, id, &h)
}

// ---- the fake server --------------------------------------------------------------

/// Reads the client's frames up to the end of a call's stream; returns the
/// call's path, or None at the end of the connection.
fn read_call(s: &mut TcpStream, preface: bool) -> Option<String> {
    if preface {
        let mut p = [0u8; 24];
        s.read_exact(&mut p).ok()?;
        assert_eq!(&p, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    }
    let mut path = None;
    loop {
        let mut h = [0u8; 9];
        s.read_exact(&mut h).ok()?;
        let len = (h[0] as usize) << 16 | (h[1] as usize) << 8 | h[2] as usize;
        let mut p = vec![0u8; len];
        s.read_exact(&mut p).ok()?;
        if h[3] == 1 {
            // POST, the scheme, then :path as a literal.
            assert_eq!(&p[..3], &[0x83, 0x86, 0x04]);
            let n = p[3] as usize;
            path = Some(String::from_utf8(p[4..4 + n].to_vec()).unwrap());
        }
        if h[3] == 0 && h[4] & 1 != 0 {
            return path;
        }
    }
}

const SETTINGS: &[u8] = &[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 100];

/// A server that answers calls with `script`, in order, on one connection,
/// then hangs up; it records the paths.
fn serve(script: Vec<Vec<u8>>) -> (u16, Arc<Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.write_all(SETTINGS).unwrap();
        let mut first = true;
        for reply in script {
            let Some(path) = read_call(&mut s, first) else { return };
            first = false;
            seen2.lock().unwrap().push(path);
            if s.write_all(&reply).is_err() {
                return;
            }
        }
    });
    (port, seen)
}

fn config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .api_key("k")
        .read_timeout(Duration::from_secs(1))
        .connect_timeout(Some(Duration::from_secs(1)))
        .max_response(64 << 10);
    cfg
}

const OPS: usize = 9;

/// Reads a point all the ways there are.
fn read_point(p: &dbio_qdrant::PointRef<'_>) {
    let _ = (p.id, p.score, format!("{p:?}"), p.id.to_string());
    for kv in p.payload.iter() {
        let Ok((_, v)) = kv else { break };
        let _ = (v.kind(), v.get::<i64>(), v.get::<&str>(), v.get::<f64>(), v.get::<bool>());
        if let ValueRef::List(l) = v {
            for x in l.iter() {
                if let Ok(ValueRef::Map(m)) = x {
                    let _ = (m.len(), m.get::<Option<i64>>("q"));
                }
            }
        }
    }
    let _ = (p.get::<&str>("t"), p.get::<i64>("n"), p.payload.len());
    if let Ok(Some(v)) = p.vectors.vector() {
        let _ = v.dense().map(|d| d.iter().sum::<f32>());
    }
    if let Ok(Some(dbio_qdrant::VectorRef::Sparse { indices, values })) = p.vectors.named("s") {
        let _ = (indices.iter().count(), values.iter().count());
    }
}

/// Runs operation `op`, reading all it can.
fn op(c: &mut Conn, op: usize) {
    match op {
        0 => {
            let Ok(mut hits) = c.search("a", &Search { vector: &[1.0], with_payload: true, ..Default::default() })
            else {
                return;
            };
            let _ = hits.count();
            while let Ok(Some(p)) = hits.next() {
                read_point(&p);
            }
        }
        1 => {
            let Ok(mut pts) = c.scroll("a", None, Some(PointId::Num(1)), 10, true) else { return };
            let _ = pts.next_offset();
            while let Ok(Some(p)) = pts.next() {
                read_point(&p);
            }
        }
        2 => {
            let Ok(mut pts) = c.get("a", &[PointId::Num(1)], true) else { return };
            while let Ok(Some(p)) = pts.next() {
                read_point(&p);
            }
        }
        3 => {
            let cond = [Condition::int("n", 1)];
            let _ = c.count("a", Some(&Filter { must: &cond, ..Default::default() }), true);
        }
        4 => {
            let payload = [("n", Value::Int(1))];
            let _ =
                c.upsert("a", &[Point { id: 1.into(), vector: &[1.0], payload: &payload, ..Default::default() }], true);
        }
        6 => {
            let pre =
                [Prefetch { query: Some(QueryKind::Nearest(Input::Dense(&[1.0]))), limit: 5, ..Default::default() }];
            let q = Query {
                prefetch: &pre,
                query: Some(QueryKind::Fusion(Fusion::Rrf)),
                with_payload: true,
                ..Default::default()
            };
            let Ok(mut hits) = c.query("a", &q) else { return };
            while let Ok(Some(p)) = hits.next() {
                read_point(&p);
            }
        }
        7 => {
            let qs = [Query::default(), Query::default()];
            let Ok(mut b) = c.query_batch("a", &qs) else { return };
            while let Ok(Some(mut pts)) = b.next() {
                while let Ok(Some(p)) = pts.next() {
                    read_point(&p);
                }
            }
        }
        8 => {
            let Ok(mut gs) = c.query_groups("a", &Query { limit: 3, ..Default::default() }, "g", 2) else {
                if let Ok(mut a) = c.aliases() {
                    while let Ok(Some(_)) = a.next() {}
                }
                return;
            };
            while let Ok(Some(mut g)) = gs.next() {
                let _ = format!("{:?}", g.key);
                while let Ok(Some(p)) = g.hits.next() {
                    read_point(&p);
                }
            }
        }
        _ => {
            if let Ok(mut n) = c.collections() {
                while let Ok(Some(_)) = n.next() {}
            }
            let _ = c.collection("a");
            let _ = c.collection_exists("a");
        }
    }
}

/// A fake server: on each connection it answers the health check, then
/// one call with the reply set, then hangs up.
struct Fake {
    port: u16,
    reply: Arc<Mutex<Vec<u8>>>,
}

fn fake() -> Fake {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let reply = Arc::new(Mutex::new(Vec::new()));
    let r2 = reply.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { return };
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let _ = s.write_all(SETTINGS);
            if read_call(&mut s, true).is_none() || s.write_all(&answer(1, &health(), 1000)).is_err() {
                continue;
            }
            if read_call(&mut s, false).is_some() {
                let r = r2.lock().unwrap().clone();
                let _ = s.write_all(&r);
            }
        }
    });
    Fake { port, reply }
}

impl Fake {
    fn run(&self, reply: Vec<u8>, ops: impl IntoIterator<Item = usize>) {
        *self.reply.lock().unwrap() = reply;
        for n in ops {
            if let Ok(mut c) = Conn::connect_config(&config(self.port)) {
                op(&mut c, n);
            }
        }
    }
}

/// Each operation's reply, on stream 3.
fn replies(chunk: usize) -> Vec<(usize, Vec<u8>)> {
    vec![
        (0, answer(3, &search_reply(), chunk)),
        (1, answer(3, &scroll_reply(), chunk)),
        (2, answer(3, &search_reply(), chunk)),
        (3, answer(3, &count_reply(), chunk)),
        (4, answer(3, &update_reply(), chunk)),
        (5, answer(3, &list_reply(), chunk)),
        (6, answer(3, &search_reply(), chunk)),
        (7, answer(3, &batch_reply(), chunk)),
        (8, answer(3, &groups_reply(), chunk)),
        (8, answer(3, &aliases_reply(), chunk)),
    ]
}

#[test]
fn whole_script_reads() {
    for chunk in [100_000, 7, 1] {
        let (port, seen) = serve(vec![
            answer(1, &health(), chunk),
            answer(3, &search_reply(), chunk),
            answer(5, &scroll_reply(), chunk),
            answer(7, &count_reply(), chunk),
            answer(9, &update_reply(), chunk),
            answer(11, &list_reply(), chunk),
            answer(13, &info_reply(), chunk),
            status(15, 5, "Not found: Collection `x` doesn%27t exist!"),
            answer(17, &health(), chunk),
        ]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let mut hits =
            c.search("a", &Search { vector: &[1.0, 2.0], with_payload: true, ..Default::default() }).unwrap();
        assert_eq!(hits.count().unwrap(), 2);
        let p = hits.next().unwrap().unwrap();
        assert_eq!((p.id, p.score), (PointId::Num(1), 0.75));
        assert_eq!((p.get::<&str>("t").unwrap(), p.get::<i64>("n").unwrap()), ("ré\"", 3));
        let l: dbio_qdrant::List<'_> = p.get("l").unwrap();
        assert_eq!(l.len(), 2);
        let d = p.vectors.vector().unwrap().unwrap().dense().unwrap();
        assert_eq!(d.iter().collect::<Vec<_>>(), [0.5, 0.25]);
        assert_eq!(hits.next().unwrap().unwrap().id, PointId::Num(2));
        assert!(hits.next().unwrap().is_none());
        let mut pts = c.scroll("a", None, None, 10, false).unwrap();
        assert_eq!(pts.next_offset(), Some(PointId::Uuid("5c56c793-69f3-4fbf-87e6-c4bf54c28c26")));
        assert_eq!(pts.next().unwrap().unwrap().get::<i64>("n").unwrap(), 3);
        assert_eq!(c.count("a", None, true).unwrap(), 42);
        let u = c.upsert("a", &[Point { id: 1.into(), vector: &[1.0], ..Default::default() }], true).unwrap();
        assert_eq!((u.operation_id, u.completed), (9, true));
        let mut names = c.collections().unwrap();
        assert_eq!((names.next().unwrap(), names.next().unwrap(), names.next().unwrap()), (Some("a"), Some("b"), None));
        let info = c.collection("a").unwrap();
        assert_eq!((info.points_count, info.segments_count), (100, 2));
        let e = c.collection("x").unwrap_err();
        assert!(e.is_not_found());
        assert_eq!(e.to_string(), "qdrant: NotFound: Not found: Collection `x` doesn't exist!");
        assert_eq!(c.health().unwrap(), "1.13.6");
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "/qdrant.Qdrant/HealthCheck",
                "/qdrant.Points/Search",
                "/qdrant.Points/Scroll",
                "/qdrant.Points/Count",
                "/qdrant.Points/Upsert",
                "/qdrant.Collections/List",
                "/qdrant.Collections/Get",
                "/qdrant.Collections/Get",
                "/qdrant.Qdrant/HealthCheck",
            ]
        );
    }
}

#[test]
fn truncated_responses() {
    let f = fake();
    for (op, full) in replies(40) {
        for cut in 0..full.len() {
            f.run(full[..cut].to_vec(), [op]);
        }
    }
}

#[test]
fn corrupted_responses() {
    let f = fake();
    for (op, full) in replies(40) {
        for at in 0..full.len() {
            for (k, b) in [0x00, 0xff, 0x80, 0x01, 0x0a, 0x7f].into_iter().enumerate() {
                let mut r = full.clone();
                r[at] = b;
                f.run(r, [(op + k * (at % 2)) % OPS]);
            }
        }
    }
}

#[test]
fn hostile_responses() {
    let f = fake();
    let deep = {
        let mut v = msg(|b| uint(b, 3, 1));
        for _ in 0..200 {
            v = msg(|b| bytes(b, 7, &msg(|b| bytes(b, 1, &v))));
        }
        msg(|b| {
            bytes(
                b,
                1,
                &msg(|b| {
                    bytes(b, 1, &msg(|b| uint(b, 1, 1)));
                    bytes(b, 2, &entry("d", v));
                }),
            )
        })
    };
    let many = msg(|b| {
        for i in 0..2000 {
            bytes(b, 1, &point(i, 6, 3));
        }
    });
    let ok_head = frame(1, 4, 3, &[0x88]);
    let trailers = frame(1, 5, 3, &field("grpc-status", "0"));
    let data = |m: &[u8]| frame(0, 0, 3, m);
    for r in [
        // Frames.
        frame(0, 0, 3, &[0; 20_000]),
        [frame(4, 0, 0, &[0, 5, 0, 0, 0, 1])].concat(),
        [frame(4, 0, 0, &[0, 4, 0x80, 0, 0, 0])].concat(),
        [frame(4, 1, 0, &[0])].concat(),
        [frame(4, 0, 3, &[])].concat(),
        [frame(6, 0, 0, &[0; 8]), answer(3, &count_reply(), 1000)].concat(),
        [frame(6, 0, 0, &[0; 7])].concat(),
        frame(7, 0, 0, &[0, 0, 0, 1, 0, 0, 0, 0]),
        frame(7, 0, 0, &[0, 0, 0, 3, 0, 0, 0, 2]),
        frame(7, 0, 3, &[0; 8]),
        frame(3, 0, 3, &[0, 0, 0, 7]),
        frame(3, 0, 3, &[0, 0, 0, 2]),
        frame(3, 0, 3, &[0, 0, 2]),
        frame(5, 4, 3, &[0, 0, 0, 2]),
        [frame(8, 0, 0, &[0x7f, 0xff, 0xff, 0xff]), frame(8, 0, 0, &[0x7f, 0xff, 0xff, 0xff])].concat(),
        frame(8, 0, 0, &[0, 0, 0, 0]),
        frame(8, 0, 3, &[0, 0, 0]),
        [frame(1, 0, 3, &[0x88]), frame(0, 0, 3, &[0])].concat(),
        [frame(1, 0, 3, &[0x88]), frame(9, 4, 5, &[])].concat(),
        frame(9, 4, 3, &[]),
        frame(0, 0, 3, &[0, 0, 0, 0, 0]),
        frame(0, 0, 0, &[]),
        frame(1, 4, 0, &[]),
        frame(1, 0x8 | 4, 3, &[9, 0x88]),
        frame(1, 0x20 | 4, 3, &[0, 0, 0]),
        frame(0x42, 0, 3, &[1, 2, 3]),
        [frame(1, 4, 5, &[0x88]), frame(0, 1, 5, &[1, 2]), answer(3, &count_reply(), 1000)].concat(),
        // Headers.
        frame(1, 5, 3, &[0xbe]),
        frame(1, 5, 3, &[0x80]),
        frame(1, 5, 3, &[0x3f, 0xe1, 0x1f]),
        frame(1, 5, 3, &[0x20, 0x88]),
        frame(1, 5, 3, &[0x40, 0x85, 0x61, 0x62]),
        frame(1, 5, 3, &[0x00, 0x81, 0x00, 0x00]),
        frame(1, 5, 3, &[0x00, 0x84, 0xff, 0xff, 0xff, 0xff, 0x00]),
        frame(1, 5, 3, &[0x0f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
        frame(1, 5, 3, &[[0x88].as_slice(), &field(":status", "x")].concat()),
        frame(1, 5, 3, &[[0x8d].as_slice(), &field("grpc-status", "0")].concat()),
        frame(1, 5, 3, &[[0x88].as_slice(), &field("grpc-status", "x"), &field("grpc-message", "%zz%")].concat()),
        frame(1, 5, 3, &[0x88]),
        [ok_head.clone(), frame(1, 4, 3, &field("grpc-status", "0"))].concat(),
        // Messages.
        [ok_head.clone(), trailers.clone()].concat(),
        [ok_head.clone(), data(&[1, 0, 0, 0, 0]), trailers.clone()].concat(),
        [ok_head.clone(), data(&[0, 0, 0, 0, 9, 1]), trailers.clone()].concat(),
        [ok_head.clone(), data(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0]), trailers.clone()].concat(),
        [
            ok_head.clone(),
            data(&[0, 0xff, 0xff, 0xff, 0xff]),
            data(&[0; 16384]),
            data(&[0; 16384]),
            data(&[0; 16384]),
            data(&[0; 16384]),
            data(&[0; 16384]),
        ]
        .concat(),
        [ok_head.clone(), data(&[0, 0, 0, 0, 0])].concat(),
        answer(3, &deep, 1000),
        answer(3, &many, 16384),
        answer(3, &[0xff; 20], 1000),
        answer(3, &[0x0a, 0x7f], 1000),
        answer(3, &[0x0b, 0x01], 1000),
        answer(3, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 6, &[1, 2, 3])))), 1000),
        answer(3, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 2, &msg(|b| bytes(b, 1, &[0xff, 0xfe])))))), 1000),
        answer(3, &msg(|b| bytes(b, 1, &msg(|b| uint(b, 3, 1)))), 1000),
        answer(
            3,
            &msg(|b| {
                bytes(
                    b,
                    1,
                    &msg(|b| {
                        bytes(b, 6, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 101, &msg(|b| bytes(b, 1, &[1, 2, 3])))))))
                    }),
                )
            }),
            1000,
        ),
        status(3, 99, "odd"),
        status(3, 16, "bad key"),
        b"HTTP/1.1 400 Bad Request\r\n\r\n".to_vec(),
        Vec::new(),
    ] {
        f.run(r, 0..OPS);
    }
}

#[test]
fn a_silent_server_times_out() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        s.write_all(SETTINGS).unwrap();
        read_call(&mut s, true);
        s.write_all(&answer(1, &health(), 1000)).unwrap();
        read_call(&mut s, false);
        // Starts an answer, then says nothing more.
        s.write_all(&frame(1, 4, 3, &[0x88])).unwrap();
        std::thread::sleep(Duration::from_secs(5));
        drop(s);
    });
    let mut cfg = config(port);
    cfg.read_timeout(Duration::from_millis(300));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let start = std::time::Instant::now();
    assert!(c.count("a", None, true).is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(!c.is_closed());
}

#[test]
fn a_server_that_is_not_http2() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { return };
            let _ = s.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
        }
    });
    assert!(Conn::connect_config(&config(port)).is_err());
    let _ = CollectionConfig { name: "a", vectors: Some(VectorParams::default()), ..Default::default() };
}

#[test]
fn queries_groups_and_aliases_read() {
    for chunk in [100_000, 5] {
        let (port, seen) = serve(vec![
            answer(1, &health(), chunk),
            answer(3, &search_reply(), chunk),
            answer(5, &batch_reply(), chunk),
            answer(7, &groups_reply(), chunk),
            answer(9, &aliases_reply(), chunk),
            answer(11, &aliases_reply(), chunk),
            answer(13, &msg(|_| {}), chunk),
            answer(15, &msg(|_| {}), chunk),
        ]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let pre = [Prefetch { query: Some(QueryKind::Nearest(Input::Dense(&[1.0]))), limit: 5, ..Default::default() }];
        let q = Query { prefetch: &pre, query: Some(QueryKind::Fusion(Fusion::Dbsf)), limit: 2, ..Default::default() };
        let mut hits = c.query("a", &q).unwrap();
        assert_eq!(hits.next().unwrap().unwrap().score, 0.75);
        assert_eq!(hits.next().unwrap().unwrap().id, PointId::Num(2));
        assert!(hits.next().unwrap().is_none());
        let mut b = c.query_batch("a", &[q, q]).unwrap();
        let mut sizes = Vec::new();
        while let Some(mut p) = b.next().unwrap() {
            let mut n = 0;
            while p.next().unwrap().is_some() {
                n += 1;
            }
            sizes.push(n);
        }
        assert_eq!(sizes, [1, 2]);
        let mut gs = c.query_groups("a", &q, "g", 2).unwrap();
        let g = gs.next().unwrap().unwrap();
        assert_eq!(g.key, GroupKey::Str("a"));
        let mut g2 = gs.next().unwrap().unwrap();
        assert_eq!(g2.key, GroupKey::Integer(7));
        assert_eq!(g2.hits.next().unwrap().unwrap().id, PointId::Num(3));
        assert!(gs.next().unwrap().is_none());
        let mut a = c.aliases().unwrap();
        assert_eq!(
            (a.next().unwrap(), a.next().unwrap(), a.next().unwrap()),
            (Some(("x", "a")), Some(("y", "b")), None)
        );
        let mut a = c.collection_aliases("a").unwrap();
        assert_eq!(a.next().unwrap(), Some(("x", "a")));
        c.create_alias("z", "a").unwrap();
        c.update_aliases(&[AliasChange::Rename { from: "z", to: "w" }, AliasChange::Delete("w")]).unwrap();
        // Usage errors are refused before anything is sent.
        let bad = Input::Sparse { indices: &[1, 2], values: &[1.0] };
        assert!(c.query("a", &Query { query: Some(QueryKind::Nearest(bad)), ..Default::default() }).is_err());
        assert!(c.query_groups("a", &Query { offset: 1, ..Default::default() }, "g", 1).is_err());
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "/qdrant.Qdrant/HealthCheck",
                "/qdrant.Points/Query",
                "/qdrant.Points/QueryBatch",
                "/qdrant.Points/QueryGroups",
                "/qdrant.Collections/ListAliases",
                "/qdrant.Collections/ListCollectionAliases",
                "/qdrant.Collections/UpdateAliases",
                "/qdrant.Collections/UpdateAliases",
            ]
        );
    }
}

fn gz(m: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    dbio_core::gzip::Gzip::new().pack(m, &mut out);
    out
}

#[test]
fn gzipped_answers() {
    let packed = gz(&search_reply());
    let search = Search { vector: &[1.0, 2.0], with_payload: true, ..Default::default() };
    // Read when compression was asked for, whatever the chunking.
    for chunk in [100_000, 7] {
        let (port, _) = serve(vec![answer_flagged(1, &gz(&health()), chunk, 1), answer_flagged(3, &packed, chunk, 1)]);
        let mut cfg = config(port);
        cfg.compress(true);
        let mut c = Conn::connect_config(&cfg).unwrap();
        let mut hits = c.search("a", &search).unwrap();
        assert_eq!(hits.count().unwrap(), 2);
        assert_eq!(hits.next().unwrap().unwrap().id, PointId::Num(1));
    }
    // Refused when it was not.
    let (port, _) = serve(vec![answer(1, &health(), 100), answer_flagged(3, &packed, 100, 1)]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    assert!(matches!(c.search("a", &search), Err(dbio_qdrant::Error::Protocol(_))));
    // Broken at every byte, or claiming more than the limit: an error,
    // never a panic.
    let mut cases: Vec<Vec<u8>> = (0..packed.len()).map(|i| packed[..i].to_vec()).collect();
    for i in 0..packed.len() {
        let mut b = packed.clone();
        b[i] ^= 0x5a;
        cases.push(b);
    }
    let mut big = packed.clone();
    let n = big.len();
    big[n - 4..].copy_from_slice(&u32::MAX.to_le_bytes());
    cases.push(big);
    for case in cases {
        let (port, _) = serve(vec![answer(1, &health(), 100), answer_flagged(3, &case, 100, 1)]);
        let mut cfg = config(port);
        cfg.compress(true);
        let mut c = Conn::connect_config(&cfg).unwrap();
        if let Ok(mut hits) = c.search("a", &search) {
            while let Ok(Some(_)) = hits.next() {}
        }
    }
}

// ---- several calls in flight ------------------------------------------------------

/// The frames of `v`, a header block and its CONTINUATION frames kept
/// together.
fn units(v: &[u8]) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    let mut at = 0;
    let mut open = false;
    while at < v.len() {
        let len = (v[at] as usize) << 16 | (v[at + 1] as usize) << 8 | v[at + 2] as usize;
        let (kind, flags) = (v[at + 3], v[at + 4]);
        let f = v[at..at + 9 + len].to_vec();
        if open {
            out.last_mut().unwrap().extend(f);
        } else {
            out.push(f);
        }
        open = matches!(kind, 1 | 9) && flags & 4 == 0;
        at += 9 + len;
    }
    out
}

/// Answers on streams 3, 5 and 7, their frames interleaved, the last
/// stream's first.
fn interleaved() -> Vec<u8> {
    let mut lists =
        [units(&answer(7, &count_reply(), 6)), units(&status(5, 5, "Not found")), units(&answer(3, &health(), 9))];
    let mut out = Vec::new();
    while lists.iter().any(|l| !l.is_empty()) {
        for l in &mut lists {
            if !l.is_empty() {
                out.extend(l.remove(0));
            }
        }
    }
    out
}

/// A server that answers each connection's health check, then reads three
/// calls sent together and writes the reply set.
fn fake_many() -> Fake {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let reply = Arc::new(Mutex::new(Vec::new()));
    let r2 = reply.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { return };
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let _ = s.write_all(SETTINGS);
            if read_call(&mut s, true).is_none() || s.write_all(&answer(1, &health(), 1000)).is_err() {
                continue;
            }
            if (0..3).all(|_| read_call(&mut s, false).is_some()) {
                let r = r2.lock().unwrap().clone();
                let _ = s.write_all(&r);
            }
        }
    });
    Fake { port, reply }
}

const MANY: [(&str, &[u8]); 3] =
    [("/qdrant.Qdrant/HealthCheck", &[]), ("/qdrant.Collections/Get", &[]), ("/qdrant.Points/Count", &[])];

#[test]
fn several_calls_answered_out_of_order() {
    let f = fake_many();
    let full = interleaved();
    *f.reply.lock().unwrap() = full.clone();
    let mut c = Conn::connect_config(&config(f.port)).unwrap();
    let mut got = Vec::new();
    c.invoke_many(&MANY, |i, r| got.push((i, r.map(|b| b.to_vec()).map_err(|e| e.is_not_found())))).unwrap();
    assert_eq!(got, [(0, Ok(health())), (1, Err(true)), (2, Ok(count_reply()))]);
    // Cut and corrupted at every point: an error or a result, never a
    // panic, and every call answered at most once, in order.
    for cut in 0..full.len() {
        *f.reply.lock().unwrap() = full[..cut].to_vec();
        if let Ok(mut c) = Conn::connect_config(&config(f.port)) {
            let mut next = 0;
            let _ = c.invoke_many(&MANY, |i, _| {
                assert_eq!(i, next);
                next += 1;
            });
        }
    }
    for at in 0..full.len() {
        for b in [0x00, 0xff, 0x80, 0x01, 0x07] {
            let mut r = full.clone();
            r[at] = b;
            *f.reply.lock().unwrap() = r;
            if let Ok(mut c) = Conn::connect_config(&config(f.port)) {
                let mut next = 0;
                let _ = c.invoke_many(&MANY, |i, _| {
                    assert_eq!(i, next);
                    next += 1;
                });
            }
        }
    }
}
