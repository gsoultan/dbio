//! Broken and hostile responses: truncated, corrupted and oversized at
//! every point, in the HTTP/2 frames, the HPACK headers and the protobuf
//! messages. The client must return an error or a result, never panic and
//! never hang. A fake server answers each call from a script.

use dbio_milvus::{
    Column, Config, Conn, Floats, Grant, HybridSearch, Id, Query, QueryIterator, Ranker, Search, SearchIterator,
    SparseRef, ValueRef, Values,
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

fn msg(f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut b = Vec::new();
    f(&mut b);
    b
}

fn packed(v: &[u64]) -> Vec<u8> {
    msg(|b| {
        for &x in v {
            varint(b, x);
        }
    })
}

fn floats(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|f| f.to_le_bytes()).collect()
}

/// A `FieldData`: type, name, then its scalars (3) or vectors (4).
fn column(t: u64, name: &str, at: u32, body: Vec<u8>, extra: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    msg(|b| {
        uint(b, 1, t);
        bytes(b, 2, name.as_bytes());
        bytes(b, at, &body);
        extra(b);
    })
}

/// Two rows of every kind of column.
fn columns(b: &mut Vec<u8>, field: u32) {
    let strs = msg(|b| {
        bytes(
            b,
            6,
            &msg(|b| {
                bytes(b, 1, "x".as_bytes());
                bytes(b, 1, "ré".as_bytes());
            }),
        )
    });
    bytes(b, field, &column(21, "s", 3, strs, |_| {}));
    let vec = msg(|b| {
        uint(b, 1, 2);
        bytes(b, 2, &msg(|b| bytes(b, 1, &floats(&[0.5, 0.25, 1.0, 2.0]))));
    });
    bytes(b, field, &column(101, "v", 4, vec, |_| {}));
    let longs = msg(|b| bytes(b, 3, &msg(|b| bytes(b, 1, &packed(&[7])))));
    bytes(b, field, &column(5, "n", 3, longs, |b| bytes(b, 7, &packed(&[1, 0]))));
    let arr = msg(|b| {
        bytes(
            b,
            8,
            &msg(|b| {
                bytes(b, 1, &msg(|b| bytes(b, 3, &msg(|b| bytes(b, 1, &packed(&[1, 2]))))));
                bytes(b, 1, &[]);
                uint(b, 2, 5);
            }),
        )
    });
    bytes(b, field, &column(22, "a", 3, arr, |_| {}));
    let meta = msg(|b| {
        bytes(
            b,
            9,
            &msg(|b| {
                bytes(b, 1, br#"{"e": [1, "x"]}"#);
                bytes(b, 1, b"{}");
            }),
        )
    });
    bytes(b, field, &column(23, "$meta", 3, meta, |b| uint(b, 6, 1)));
    let sp = msg(|b| {
        uint(b, 1, 10);
        bytes(
            b,
            6,
            &msg(|b| {
                bytes(b, 1, &[1, 0, 0, 0, 0, 0, 0x80, 0x3f]);
                bytes(b, 1, &[]);
                uint(b, 2, 10);
            }),
        );
    });
    bytes(b, field, &column(104, "sp", 4, sp, |_| {}));
    let fl = msg(|b| bytes(b, 4, &msg(|b| bytes(b, 1, &floats(&[1.5, 2.5])))));
    bytes(b, field, &column(10, "f", 3, fl, |_| {}));
    let d = msg(|b| {
        bytes(b, 5, &msg(|b| bytes(b, 1, &[0.5f64, 1.5].iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<_>>())))
    });
    bytes(b, field, &column(11, "d", 3, d, |_| {}));
    let bv = msg(|b| {
        uint(b, 1, 8);
        bytes(b, 3, &[1, 2]);
    });
    bytes(b, field, &column(100, "bv", 4, bv, |_| {}));
}

fn names_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(b, 2, b"a");
        bytes(b, 2, b"b");
    })
}

fn search_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(
            b,
            2,
            &msg(|b| {
                uint(b, 1, 2);
                uint(b, 2, 1);
                columns(b, 3);
                bytes(b, 4, &floats(&[0.9, 0.8]));
                bytes(b, 5, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 1, &packed(&[1, 2]))))));
                bytes(b, 6, &packed(&[1, 1]));
            }),
        );
    })
}

fn iter_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(
            b,
            2,
            &msg(|b| {
                uint(b, 1, 1);
                uint(b, 2, 2);
                columns(b, 3);
                bytes(b, 4, &floats(&[0.9, 0.8]));
                bytes(b, 5, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 1, &packed(&[1, 2]))))));
                bytes(b, 6, &packed(&[2]));
                bytes(
                    b,
                    11,
                    &msg(|b| {
                        bytes(b, 1, b"tok");
                        b.push(0x15);
                        b.extend_from_slice(&0.8f32.to_le_bytes());
                    }),
                );
            }),
        );
        uint(b, 4, 77);
    })
}

fn members_reply() -> Vec<u8> {
    let entity = |n: &str| msg(|b| bytes(b, 1, n.as_bytes()));
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(
            b,
            2,
            &msg(|b| {
                bytes(b, 1, &entity("r1"));
                bytes(b, 2, &entity("u1"));
                bytes(b, 2, &entity("u2"));
            }),
        );
        bytes(b, 2, &msg(|b| bytes(b, 1, &entity("r2"))));
    })
}

fn grants_reply() -> Vec<u8> {
    let entity = |n: &str| msg(|b| bytes(b, 1, n.as_bytes()));
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(
            b,
            2,
            &msg(|b| {
                bytes(b, 1, &entity("r1"));
                bytes(b, 2, &entity("Collection"));
                bytes(b, 3, b"*");
                bytes(
                    b,
                    4,
                    &msg(|b| {
                        bytes(b, 1, &entity("root"));
                        bytes(b, 2, &entity("Search"));
                    }),
                );
                bytes(b, 5, b"default");
            }),
        );
    })
}

fn alias_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(b, 3, b"al");
        bytes(b, 4, b"a");
    })
}

fn query_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        columns(b, 2);
    })
}

fn mutation_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(
            b,
            2,
            &msg(|b| {
                bytes(
                    b,
                    2,
                    &msg(|b| {
                        bytes(b, 1, b"a");
                        bytes(b, 1, b"b");
                    }),
                )
            }),
        );
        uint(b, 6, 2);
        uint(b, 9, 99);
    })
}

fn describe_reply() -> Vec<u8> {
    let kv = |k: &str, v: &str| {
        msg(|b| {
            bytes(b, 1, k.as_bytes());
            bytes(b, 2, v.as_bytes());
        })
    };
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(
            b,
            2,
            &msg(|b| {
                bytes(b, 1, b"a");
                bytes(
                    b,
                    4,
                    &msg(|b| {
                        uint(b, 1, 100);
                        bytes(b, 2, b"id");
                        uint(b, 3, 1);
                        uint(b, 5, 5);
                    }),
                );
                bytes(
                    b,
                    4,
                    &msg(|b| {
                        bytes(b, 2, b"v");
                        uint(b, 5, 101);
                        bytes(b, 6, &kv("dim", "8"));
                    }),
                );
                bytes(
                    b,
                    4,
                    &msg(|b| {
                        bytes(b, 2, b"$meta");
                        uint(b, 12, 1);
                    }),
                );
                uint(b, 5, 1);
            }),
        );
        uint(b, 3, 42);
        uint(b, 7, 1_700_000_000_000);
        uint(b, 8, 1);
        uint(b, 11, 2);
        bytes(b, 13, &kv("collection.ttl.seconds", "60"));
    })
}

fn indexes_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        bytes(
            b,
            2,
            &msg(|b| {
                bytes(b, 1, b"v_idx");
                bytes(
                    b,
                    3,
                    &msg(|b| {
                        bytes(b, 1, b"index_type");
                        bytes(b, 2, b"HNSW");
                    }),
                );
                bytes(b, 4, b"v");
                uint(b, 5, 10);
                uint(b, 6, 10);
                uint(b, 7, 3);
            }),
        );
    })
}

/// A Milvus error, as a whole `common.Status`.
fn refused() -> Vec<u8> {
    msg(|b| {
        uint(b, 1, 4);
        bytes(b, 2, b"collection not found[collection=x]");
        uint(b, 3, 100);
    })
}

/// A Milvus error, in a response's status.
fn refused_in() -> Vec<u8> {
    msg(|b| bytes(b, 1, &refused()))
}

fn bool_reply() -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, &[]);
        uint(b, 2, 1);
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
        .user("root", "Milvus")
        .read_timeout(Duration::from_secs(1))
        .connect_timeout(Some(Duration::from_secs(1)))
        .load_timeout(Duration::from_millis(200))
        .max_response(64 << 10);
    cfg
}

const OPS: usize = 10;

/// Reads a value all the ways there are.
fn read_value(v: ValueRef<'_>) {
    let _ = (v.kind(), format!("{v:?}"));
    match v {
        ValueRef::FloatVector(f) => {
            let _ = f.iter().sum::<f32>();
        }
        ValueRef::Sparse(s) => {
            let _ = s.iter().count();
        }
        ValueRef::Array(a) => {
            for x in a.iter() {
                read_value(x);
            }
            let _ = (a.get(1), a.element_type());
        }
        _ => {}
    }
}

fn read_results(r: &dbio_milvus::Results<'_>) {
    let _ = (r.len(), r.column_count());
    for c in r.columns() {
        let _ = (c.name, c.data_type, c.dim, c.len(), c.is_null(0));
        for v in c.iter() {
            read_value(v);
        }
        for i in 0..c.len() + 1 {
            if let Ok(v) = c.value(i) {
                read_value(v);
            }
            let _ = c.values().get(i);
        }
    }
    for i in 0..r.len() {
        let row = r.row(i);
        let _ = (row.get::<&str>("s"), row.get::<Floats>("v"), row.get::<Option<i64>>("n"), row.get::<Values>("a"));
        let _ = (row.get::<SparseRef>("sp"), row.get::<f32>("f"), row.get::<f64>("d"), row.get::<&[u8]>("bv"));
        let _ = row.dynamic("e");
    }
}

/// Runs operation `op`, reading all it can.
fn op(c: &mut Conn, op: usize) {
    match op {
        0 => {
            let q: &[f32] = &[1.0, 2.0];
            let Ok(mut hits) = c.search("a", &Search { vectors: &[q], limit: 2, ..Default::default() }) else { return };
            let _ = (hits.queries(), hits.len());
            read_results(hits.results());
            while let Some(h) = hits.next() {
                let _ = (h.query, h.id.to_string(), h.score, h.fields.get::<&str>("s"), h.fields.dynamic("e"));
            }
        }
        1 => {
            let Ok(r) = c.query("a", &Query { filter: "id > 0", ..Default::default() }) else { return };
            read_results(&r);
        }
        2 => {
            let Ok(m) = c.insert("a", "", &[Column::int64("id", &[1])]) else { return };
            let _ = (m.count, m.timestamp, m.ids.iter().count(), m.ids.get(1));
        }
        3 => {
            let Ok(info) = c.describe_collection("a") else { return };
            let _ = (info.id, info.shards, info.consistency, format!("{info:?}"));
            for f in info.schema.fields() {
                let _ = (f.name, f.dim, f.data_type.name());
            }
            let mut p = info.properties;
            while let Ok(Some(_)) = p.next() {}
        }
        4 => {
            if let Ok(mut idx) = c.describe_indexes("a", "") {
                while let Ok(Some(i)) = idx.next() {
                    let _ = (i.name, i.state_name(), i.params().get("index_type"));
                }
            }
        }
        6 => {
            let q: &[f32] = &[1.0, 2.0];
            let mut it = SearchIterator::new(2);
            let s = Search { vectors: &[q], limit: 1, ..Default::default() };
            for _ in 0..2 {
                let Ok(Some(mut hits)) = c.search_next("a", &s, &mut it) else { break };
                while let Some(h) = hits.next() {
                    let _ = (h.id.to_string(), h.fields.get::<&str>("s"));
                }
            }
            let reqs = [s, s];
            let h =
                HybridSearch { requests: &reqs, ranker: Ranker::Weighted(&[0.5, 0.5]), limit: 2, ..Default::default() };
            if let Ok(mut hits) = c.hybrid_search("a", &h) {
                while hits.next().is_some() {}
            }
        }
        7 => {
            let mut it = QueryIterator::new("id", 2);
            for _ in 0..2 {
                let Ok(Some(r)) = c.query_next("a", &Query::default(), &mut it) else { break };
                read_results(&r);
            }
        }
        8 => {
            if let Ok(mut m) = c.roles("") {
                while let Ok(Some(mut r)) = m.next() {
                    while let Ok(Some(_)) = r.next() {}
                }
            }
            if let Ok(mut n) = c.users() {
                while let Ok(Some(_)) = n.next() {}
            }
        }
        9 => {
            if let Ok(mut g) = c.grants("r", "", "") {
                while let Ok(Some(g)) = g.next() {
                    let _ = format!("{g:?}");
                }
            }
            let _ = c.describe_alias("al").map(|s| s.len());
            if let Ok(mut n) = c.aliases("a") {
                while let Ok(Some(_)) = n.next() {}
            }
        }
        _ => {
            let _ = c.has_collection("a");
            let _ = c.version();
            let _ = c.load_state("a");
            let _ = c.delete("a", "", "id > 0");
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
            if read_call(&mut s, true).is_none() || s.write_all(&answer(1, &names_reply(), 1000)).is_err() {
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
        (1, answer(3, &query_reply(), chunk)),
        (2, answer(3, &mutation_reply(), chunk)),
        (3, answer(3, &describe_reply(), chunk)),
        (4, answer(3, &indexes_reply(), chunk)),
        (5, answer(3, &bool_reply(), chunk)),
        (6, answer(3, &iter_reply(), chunk)),
        (7, answer(3, &query_reply(), chunk)),
        (8, answer(3, &members_reply(), chunk)),
        (9, answer(3, &grants_reply(), chunk)),
        (9, answer(3, &alias_reply(), chunk)),
    ]
}

#[test]
fn whole_script_reads() {
    for chunk in [100_000, 7, 1] {
        let (port, seen) = serve(vec![
            answer(1, &names_reply(), chunk),
            answer(3, &search_reply(), chunk),
            answer(5, &query_reply(), chunk),
            answer(7, &mutation_reply(), chunk),
            answer(9, &describe_reply(), chunk),
            answer(11, &indexes_reply(), chunk),
            answer(13, &refused(), chunk),
            answer(15, &refused_in(), chunk),
            status(17, 16, "auth%20failed"),
            answer(19, &bool_reply(), chunk),
        ]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        {
            let q: &[f32] = &[1.0, 2.0];
            let mut hits = c.search("a", &Search { vectors: &[q], limit: 1, ..Default::default() }).unwrap();
            assert_eq!((hits.queries(), hits.len()), (2, 2));
            let h = hits.next().unwrap();
            assert_eq!((h.query, h.id, h.score), (0, Id::Int(1), 0.9));
            assert_eq!(h.fields.get::<&str>("s").unwrap(), "x");
            assert_eq!(h.fields.get::<Floats>("v").unwrap().iter().collect::<Vec<_>>(), [0.5, 0.25]);
            assert_eq!(h.fields.get::<Option<i64>>("n").unwrap(), Some(7));
            assert_eq!(h.fields.dynamic("e").unwrap(), Some(&br#"[1, "x"]"#[..]));
            let h = hits.next().unwrap();
            assert_eq!((h.query, h.id), (1, Id::Int(2)));
            assert_eq!(h.fields.get::<Option<i64>>("n").unwrap(), None);
            assert_eq!(h.fields.get::<&str>("s").unwrap(), "ré");
            assert_eq!(h.fields.dynamic("e").unwrap(), None);
            assert!(hits.next().is_none());
        }
        {
            let r = c.query("a", &Query { filter: "id > 0", ..Default::default() }).unwrap();
            assert_eq!((r.len(), r.column_count()), (2, 9));
            let a: Values = r.row(0).get("a").unwrap();
            assert_eq!(a.iter().map(|v| format!("{v:?}")).collect::<Vec<_>>(), ["Long(1)", "Long(2)"]);
            let sp: SparseRef = r.row(0).get("sp").unwrap();
            assert_eq!(sp.iter().collect::<Vec<_>>(), [(1, 1.0)]);
            assert_eq!(r.row(1).get::<f64>("d").unwrap(), 1.5);
            assert_eq!(r.row(1).get::<&[u8]>("bv").unwrap(), &[2]);
        }
        {
            let m = c.insert("a", "", &[Column::int64("id", &[1, 2])]).unwrap();
            assert_eq!((m.count, m.timestamp), (2, 99));
            assert_eq!(m.ids.iter().collect::<Vec<_>>(), [Id::Str("a"), Id::Str("b")]);
        }
        {
            let info = c.describe_collection("a").unwrap();
            assert_eq!((info.id, info.shards, info.created_ms), (42, 1, 1_700_000_000_000));
            assert_eq!(info.schema.fields().map(|f| f.name).collect::<Vec<_>>(), ["id", "v"]);
            assert_eq!(info.schema.field("v").unwrap().dim, 8);
            assert_eq!(info.properties.get("collection.ttl.seconds").unwrap(), Some("60"));
        }
        {
            let mut idx = c.describe_indexes("a", "").unwrap();
            let i = idx.next().unwrap().unwrap();
            assert_eq!((i.name, i.field, i.state_name()), ("v_idx", "v", "Finished"));
        }
        let e = c.drop_collection("x").unwrap_err();
        assert!(e.is_not_found());
        assert_eq!(e.to_string(), "milvus: collection not found[collection=x] (code 100)");
        assert!(c.has_collection("x").unwrap_err().is_not_found());
        let e = c.has_collection("x").unwrap_err();
        assert_eq!((e.grpc_code(), e.to_string().as_str()), (Some(16), "milvus: Unauthenticated: auth failed"));
        assert!(c.has_collection("a").unwrap());
        let m = "/milvus.proto.milvus.MilvusService/";
        let want: Vec<String> = [
            "ShowCollections",
            "Search",
            "Query",
            "Insert",
            "DescribeCollection",
            "DescribeIndex",
            "DropCollection",
            "HasCollection",
            "HasCollection",
            "HasCollection",
        ]
        .iter()
        .map(|x| format!("{m}{x}"))
        .collect();
        assert_eq!(*seen.lock().unwrap(), want);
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
    for (op, full) in replies(64) {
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
    let nested = msg(|b| {
        bytes(b, 1, &[]);
        let inner = msg(|b| bytes(b, 8, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 3, &[]))))));
        let arr = msg(|b| bytes(b, 8, &msg(|b| bytes(b, 1, &inner))));
        bytes(b, 2, &column(22, "a", 3, arr, |_| {}));
    });
    let many = msg(|b| {
        bytes(b, 1, &[]);
        for i in 0..2000 {
            bytes(
                b,
                2,
                &column(5, &format!("c{i}"), 3, msg(|b| bytes(b, 3, &msg(|b| bytes(b, 1, &packed(&[1, 2]))))), |_| {}),
            );
        }
    });
    let search_with = |data: Vec<u8>| {
        msg(|b| {
            bytes(b, 1, &[]);
            bytes(b, 2, &data);
        })
    };
    let ok_head = frame(1, 4, 3, &[0x88]);
    let trailers = frame(1, 5, 3, &field("grpc-status", "0"));
    let data = |m: &[u8]| frame(0, 0, 3, m);
    for r in [
        // Frames.
        frame(0, 0, 3, &[0; 20_000]),
        [frame(4, 0, 0, &[0, 5, 0, 0, 0, 1])].concat(),
        [frame(4, 0, 0, &[0, 4, 0x80, 0, 0, 0])].concat(),
        [frame(4, 1, 0, &[0])].concat(),
        [frame(6, 0, 0, &[0; 8]), answer(3, &bool_reply(), 1000)].concat(),
        frame(7, 0, 0, &[0, 0, 0, 1, 0, 0, 0, 0]),
        frame(7, 0, 0, &[0, 0, 0, 3, 0, 0, 0, 2]),
        frame(3, 0, 3, &[0, 0, 0, 7]),
        frame(3, 0, 3, &[0, 0, 0, 2]),
        frame(8, 0, 3, &[0, 0, 0]),
        [frame(1, 0, 3, &[0x88]), frame(9, 4, 5, &[])].concat(),
        frame(1, 0x8 | 4, 3, &[9, 0x88]),
        // Headers.
        frame(1, 5, 3, &[0xbe]),
        frame(1, 5, 3, &[0x3f, 0xe1, 0x1f]),
        frame(1, 5, 3, &[[0x88].as_slice(), &field("grpc-status", "x"), &field("grpc-message", "%zz%")].concat()),
        // Messages.
        [ok_head.clone(), trailers.clone()].concat(),
        [ok_head.clone(), data(&[1, 0, 0, 0, 0]), trailers.clone()].concat(),
        [ok_head.clone(), data(&[0, 0, 0, 0, 9, 1]), trailers.clone()].concat(),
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
        answer(3, &nested, 1000),
        answer(3, &many, 16384),
        answer(3, &[0xff; 20], 1000),
        answer(3, &[0x0a, 0x7f], 1000),
        answer(3, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 2, &[0xff, 0xfe])))), 1000),
        answer(3, &msg(|b| bytes(b, 1, &msg(|b| uint(b, 3, 1)))), 1000),
        answer(3, &msg(|b| uint(b, 1, 1)), 1000),
        // Search results whose counts do not add up.
        answer(
            3,
            &search_with(msg(|b| {
                bytes(b, 4, &floats(&[0.9]));
                bytes(b, 6, &packed(&[u64::MAX, 2]));
            })),
            1000,
        ),
        answer(
            3,
            &search_with(msg(|b| {
                bytes(b, 4, &floats(&[0.9]));
                bytes(b, 5, &msg(|b| bytes(b, 1, &msg(|b| bytes(b, 1, &packed(&[1, 2]))))));
                bytes(b, 6, &packed(&[1]));
            })),
            1000,
        ),
        answer(
            3,
            &search_with(msg(|b| {
                bytes(b, 4, &floats(&[0.9]));
                bytes(
                    b,
                    5,
                    &msg(|b| {
                        bytes(b, 1, &msg(|b| bytes(b, 1, &packed(&[1]))));
                        bytes(b, 2, &msg(|b| bytes(b, 1, b"a")));
                    }),
                );
                bytes(b, 6, &packed(&[1]));
            })),
            1000,
        ),
        // Vectors whose sizes do not fit.
        answer(
            3,
            &msg(|b| {
                bytes(b, 1, &[]);
                bytes(
                    b,
                    2,
                    &column(
                        101,
                        "v",
                        4,
                        msg(|b| {
                            uint(b, 1, 3);
                            bytes(b, 2, &msg(|b| bytes(b, 1, &floats(&[1.0, 2.0]))));
                        }),
                        |_| {},
                    ),
                );
            }),
            1000,
        ),
        answer(
            3,
            &msg(|b| {
                bytes(b, 1, &[]);
                bytes(
                    b,
                    2,
                    &column(
                        101,
                        "v",
                        4,
                        msg(|b| {
                            uint(b, 1, u64::MAX);
                            bytes(b, 2, &msg(|b| bytes(b, 1, &floats(&[1.0]))));
                        }),
                        |_| {},
                    ),
                );
            }),
            1000,
        ),
        answer(
            3,
            &msg(|b| {
                bytes(b, 1, &[]);
                bytes(b, 2, &column(104, "sp", 4, msg(|b| bytes(b, 6, &msg(|b| bytes(b, 1, &[1, 2, 3])))), |_| {}));
            }),
            1000,
        ),
        // More valid flags than values, and fewer.
        answer(
            3,
            &msg(|b| {
                bytes(b, 1, &[]);
                bytes(
                    b,
                    2,
                    &column(5, "n", 3, msg(|b| bytes(b, 3, &msg(|b| bytes(b, 1, &packed(&[1, 2, 3]))))), |b| {
                        bytes(b, 7, &packed(&[1, 1]))
                    }),
                );
            }),
            1000,
        ),
        answer(
            3,
            &msg(|b| {
                bytes(b, 1, &[]);
                bytes(
                    b,
                    2,
                    &column(5, "n", 3, msg(|b| bytes(b, 3, &msg(|b| bytes(b, 1, &packed(&[1]))))), |b| {
                        bytes(b, 7, &packed(&[0, 0, 1, 1]))
                    }),
                );
            }),
            1000,
        ),
        answer(
            3,
            &msg(|b| {
                bytes(b, 1, &[]);
                bytes(
                    b,
                    2,
                    &column(23, "$meta", 3, msg(|b| bytes(b, 9, &msg(|b| bytes(b, 1, b"[1]")))), |b| uint(b, 6, 1)),
                );
            }),
            1000,
        ),
        answer(3, &msg(|b| uint(b, 2, 7)), 1000),
        status(3, 99, "odd"),
        status(3, 16, "bad login"),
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
        s.write_all(&answer(1, &names_reply(), 1000)).unwrap();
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
    assert!(c.has_collection("a").is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(!c.is_closed());
}

#[test]
fn a_collection_that_never_loads_times_out() {
    // LoadCollection succeeds; GetLoadState says Loading for ever.
    let loading = msg(|b| {
        bytes(b, 1, &[]);
        uint(b, 2, 2);
    });
    let mut script = vec![answer(1, &names_reply(), 1000), answer(3, &[], 1000)];
    for i in 0..100 {
        script.push(answer(5 + 2 * i, &loading, 1000));
    }
    let (port, _) = serve(script);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    let start = std::time::Instant::now();
    let e = c.load_collection("a").unwrap_err();
    assert!(matches!(e, dbio_milvus::Error::Io(ref io) if io.kind() == std::io::ErrorKind::TimedOut), "{e}");
    assert!(start.elapsed() < Duration::from_secs(2));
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
}

#[test]
fn iterators_roles_grants_and_aliases_read() {
    for chunk in [100_000, 5] {
        let (port, seen) = serve(vec![
            answer(1, &names_reply(), chunk),
            answer(3, &iter_reply(), chunk),
            answer(5, &iter_reply(), chunk),
            answer(7, &search_reply(), chunk),
            answer(9, &members_reply(), chunk),
            answer(11, &grants_reply(), chunk),
            answer(13, &alias_reply(), chunk),
            answer(
                15,
                &msg(|b| {
                    bytes(b, 1, &[]);
                    bytes(b, 4, b"x");
                    bytes(b, 4, b"y");
                }),
                chunk,
            ),
            answer(17, &msg(|_| {}), chunk),
            answer(19, &msg(|_| {}), chunk),
            answer(21, &msg(|_| {}), chunk),
        ]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let q: &[f32] = &[1.0, 2.0];
        let s = Search { vectors: &[q], limit: 1, ..Default::default() };
        let mut it = SearchIterator::new(2).limit(3);
        let mut hits = c.search_next("a", &s, &mut it).unwrap().unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits.next().unwrap().id, Id::Int(1));
        assert_eq!((it.seen(), it.is_done()), (2, false));
        assert_eq!(c.search_next("a", &s, &mut it).unwrap().unwrap().len(), 2);
        assert!(it.is_done());
        assert!(c.search_next("a", &s, &mut it).unwrap().is_none());
        let reqs = [s, s];
        let h = HybridSearch { requests: &reqs, limit: 2, ..Default::default() };
        assert_eq!(c.hybrid_search("a", &h).unwrap().len(), 2);
        let mut m = c.roles("").unwrap();
        let mut r = m.next().unwrap().unwrap();
        assert_eq!(
            (r.name, r.next().unwrap(), r.next().unwrap(), r.next().unwrap()),
            ("r1", Some("u1"), Some("u2"), None)
        );
        let mut r = m.next().unwrap().unwrap();
        assert_eq!((r.name, r.next().unwrap()), ("r2", None));
        assert!(m.next().unwrap().is_none());
        {
            let g = c.grants("r1", "", "").unwrap().next().unwrap().unwrap();
            assert_eq!(
                g,
                Grant {
                    role: "r1",
                    object: "Collection",
                    object_name: "*",
                    privilege: "Search",
                    db: "default",
                    grantor: "root"
                }
            );
        }
        assert_eq!(c.describe_alias("al").unwrap(), "a");
        let mut n = c.aliases("a").unwrap();
        assert_eq!((n.next().unwrap(), n.next().unwrap(), n.next().unwrap()), (Some("x"), Some("y"), None));
        c.create_user("u", "p").unwrap();
        c.grant_role("u", "r1").unwrap();
        c.grant_privilege(&Grant { role: "r1", object: "Global", privilege: "*", ..Default::default() }).unwrap();
        // Refused before anything is sent.
        assert!(c.create_alias("", "x").is_err());
        assert!(c.hybrid_search("a", &HybridSearch { limit: 1, ..Default::default() }).is_err());
        assert!(
            c.search_next(
                "a",
                &Search { vectors: &[q, q], limit: 1, ..Default::default() },
                &mut SearchIterator::new(1)
            )
            .is_err()
        );
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "/milvus.proto.milvus.MilvusService/ShowCollections",
                "/milvus.proto.milvus.MilvusService/Search",
                "/milvus.proto.milvus.MilvusService/Search",
                "/milvus.proto.milvus.MilvusService/HybridSearch",
                "/milvus.proto.milvus.MilvusService/SelectRole",
                "/milvus.proto.milvus.MilvusService/SelectGrant",
                "/milvus.proto.milvus.MilvusService/DescribeAlias",
                "/milvus.proto.milvus.MilvusService/ListAliases",
                "/milvus.proto.milvus.MilvusService/CreateCredential",
                "/milvus.proto.milvus.MilvusService/OperateUserRole",
                "/milvus.proto.milvus.MilvusService/OperatePrivilege",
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
    let q: &[f32] = &[1.0, 2.0];
    let search = Search { vectors: &[q], limit: 1, ..Default::default() };
    // Read when compression was asked for, whatever the chunking.
    for chunk in [100_000, 7] {
        let (port, _) =
            serve(vec![answer_flagged(1, &gz(&names_reply()), chunk, 1), answer_flagged(3, &packed, chunk, 1)]);
        let mut cfg = config(port);
        cfg.compress(true);
        let mut c = Conn::connect_config(&cfg).unwrap();
        let mut hits = c.search("a", &search).unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits.next().unwrap().id, Id::Int(1));
    }
    // Refused when it was not.
    let (port, _) = serve(vec![answer(1, &names_reply(), 100), answer_flagged(3, &packed, 100, 1)]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    assert!(matches!(c.search("a", &search), Err(dbio_milvus::Error::Protocol(_))));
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
        let (port, _) = serve(vec![answer(1, &names_reply(), 100), answer_flagged(3, &case, 100, 1)]);
        let mut cfg = config(port);
        cfg.compress(true);
        let mut c = Conn::connect_config(&cfg).unwrap();
        if let Ok(mut hits) = c.search("a", &search) {
            while hits.next().is_some() {}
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
/// stream's first: a write, a write Milvus refused, and a gRPC error.
fn interleaved() -> Vec<u8> {
    let mut lists = [
        units(&status(7, 14, "unavailable")),
        units(&answer(5, &refused_in(), 6)),
        units(&answer(3, &mutation_reply(), 9)),
    ];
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

/// A server that answers each connection's first call, then reads three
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
            if read_call(&mut s, true).is_none() || s.write_all(&answer(1, &names_reply(), 1000)).is_err() {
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

#[test]
fn several_calls_answered_out_of_order() {
    let f = fake_many();
    let full = interleaved();
    let cols = [Column::int64("id", &[1, 2])];
    let batches: [&[Column]; 3] = [&cols, &cols, &cols];
    *f.reply.lock().unwrap() = full.clone();
    let mut c = Conn::connect_config(&config(f.port)).unwrap();
    let mut got = Vec::new();
    c.insert_many("c", "", &batches, |i, m| got.push((i, m.map(|m| m.count).map_err(|e| e.to_string())))).unwrap();
    assert_eq!(got.len(), 3);
    assert_eq!(got[0], (0, Ok(2)));
    assert!(got[1].1.as_ref().is_err_and(|e| e.contains("collection not found")));
    assert!(got[2].1.as_ref().is_err_and(|e| e.contains("unavailable")));
    // Cut and corrupted at every point: an error or a result, never a
    // panic, and every call answered at most once, in order.
    let run = |reply: Vec<u8>| {
        *f.reply.lock().unwrap() = reply;
        if let Ok(mut c) = Conn::connect_config(&config(f.port)) {
            let mut next = 0;
            let _ = c.insert_many("c", "", &batches, |i, _| {
                assert_eq!(i, next);
                next += 1;
            });
        }
    };
    for cut in 0..full.len() {
        run(full[..cut].to_vec());
    }
    for at in 0..full.len() {
        for b in [0x00, 0xff, 0x80, 0x01, 0x07] {
            let mut r = full.clone();
            r[at] = b;
            run(r);
        }
    }
}
