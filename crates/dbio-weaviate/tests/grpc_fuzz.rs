//! The gRPC client against a fake server whose answers are truncated and
//! corrupted at every point: an error or a result, never a panic or a
//! hang.

use dbio_weaviate::{Config, GrpcConn, GrpcSearch, GrpcValue, NearVector};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::Duration;

fn varint(b: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        b.push(v as u8 | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}

fn bytes(b: &mut Vec<u8>, f: u32, v: &[u8]) {
    varint(b, u64::from(f << 3 | 2));
    varint(b, v.len() as u64);
    b.extend_from_slice(v);
}

fn uint(b: &mut Vec<u8>, f: u32, v: u64) {
    varint(b, u64::from(f << 3));
    varint(b, v);
}

fn msg(f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut b = Vec::new();
    f(&mut b);
    b
}

fn prop(name: &str, value: Vec<u8>) -> Vec<u8> {
    msg(|b| {
        bytes(b, 1, name.as_bytes());
        bytes(b, 2, &value);
    })
}

/// A `SearchReply` of two hits, each with every kind of value.
fn reply() -> Vec<u8> {
    let hit = |id: &str| {
        let list = msg(|b| bytes(b, 8, &msg(|b| bytes(b, 1, b"x"))));
        let ints = msg(|b| bytes(b, 7, &msg(|b| bytes(b, 1, &5i64.to_le_bytes()))));
        let obj = msg(|b| bytes(b, 1, &prop("inner", msg(|b| bytes(b, 13, b"y")))));
        let mut props = Vec::new();
        bytes(&mut props, 1, &prop("t", msg(|b| bytes(b, 13, "ré".as_bytes()))));
        bytes(&mut props, 1, &prop("n", msg(|b| uint(b, 8, 3))));
        bytes(&mut props, 1, &prop("l", msg(|b| bytes(b, 5, &list))));
        bytes(&mut props, 1, &prop("i", msg(|b| bytes(b, 5, &ints))));
        bytes(&mut props, 1, &prop("o", msg(|b| bytes(b, 4, &obj))));
        msg(|b| {
            bytes(b, 1, &msg(|b| bytes(b, 11, &props)));
            bytes(
                b,
                2,
                &msg(|b| {
                    bytes(b, 1, id.as_bytes());
                    bytes(b, 19, &[0, 0, 128, 63]);
                }),
            );
        })
    };
    msg(|b| {
        bytes(b, 2, &hit("a"));
        bytes(b, 2, &hit("b"));
    })
}

fn frame(kind: u8, flags: u8, id: u32, payload: &[u8]) -> Vec<u8> {
    let n = payload.len() as u32;
    let mut f = vec![(n >> 16) as u8, (n >> 8) as u8, n as u8, kind, flags];
    f.extend_from_slice(&id.to_be_bytes());
    f.extend_from_slice(payload);
    f
}

/// An answer on stream `id`: `:status 200`, the message, and trailers.
fn answer(id: u32, m: &[u8]) -> Vec<u8> {
    let mut r = frame(1, 4, id, &[0x88]);
    let mut body = vec![0];
    body.extend_from_slice(&(m.len() as u32).to_be_bytes());
    body.extend_from_slice(m);
    r.extend(frame(0, 0, id, &body));
    let mut t = vec![0, 11];
    t.extend_from_slice(b"grpc-status");
    t.push(1);
    t.push(b'0');
    r.extend(frame(1, 5, id, &t));
    r
}

const SETTINGS: &[u8] = &[0, 0, 0, 4, 0, 0, 0, 0, 0];

/// A server that answers one call with `reply` on each connection.
fn serve(replies: Vec<Vec<u8>>) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for reply in replies {
            let Ok((mut s, _)) = l.accept() else { return };
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let _ = s.write_all(SETTINGS);
            let mut pre = [0u8; 24];
            if s.read_exact(&mut pre).is_err() {
                continue;
            }
            // Read frames to the end of the request's stream.
            loop {
                let mut h = [0u8; 9];
                if s.read_exact(&mut h).is_err() {
                    break;
                }
                let len = (h[0] as usize) << 16 | (h[1] as usize) << 8 | h[2] as usize;
                let mut p = vec![0u8; len];
                if s.read_exact(&mut p).is_err() {
                    break;
                }
                if h[3] == 0 && h[4] & 1 != 0 {
                    let _ = s.write_all(&reply);
                    break;
                }
            }
            let _ = s.shutdown(std::net::Shutdown::Write);
        }
    });
    port
}

fn config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", 8080)
        .grpc_port(port)
        .api_key("k")
        .read_timeout(Duration::from_secs(1))
        .connect_timeout(Some(Duration::from_secs(1)));
    cfg
}

/// Reads every hit all the ways there are.
fn read_all(g: &mut GrpcConn) {
    let s = GrpcSearch {
        collection: "A",
        near_vector: Some(NearVector { vector: &[1.0], ..Default::default() }),
        ..Default::default()
    };
    let Ok(mut hits) = g.search(&s) else { return };
    while let Ok(Some(h)) = hits.next() {
        let _ = h.vector().map(|v| v.iter().sum::<f32>());
        let mut p = h.properties().iter();
        while let Ok(Some((_, v))) = p.next() {
            match v {
                GrpcValue::List(l) => {
                    if let Some(mut t) = l.texts() {
                        while let Ok(Some(_)) = t.next() {}
                    }
                    let _ = l.ints().map(|i| i.sum::<i64>());
                    let _ = l.numbers().map(|i| i.sum::<f64>());
                    if let Some(mut o) = l.objects() {
                        while let Ok(Some(_)) = o.next() {}
                    }
                }
                GrpcValue::Object(o) => {
                    let _ = o.get("inner");
                }
                _ => {}
            }
        }
    }
}

#[test]
fn whole_reply_reads() {
    let port = serve(vec![answer(1, &reply())]);
    let mut g = GrpcConn::connect_config(&config(port)).unwrap();
    let s = GrpcSearch { collection: "A", ..Default::default() };
    let mut hits = g.search(&s).unwrap();
    assert_eq!(hits.len(), 2);
    let h = hits.next().unwrap().unwrap();
    assert_eq!((h.id, h.get::<&str>("t").unwrap(), h.get::<i64>("n").unwrap()), ("a", "ré", 3));
    assert_eq!(h.vector().unwrap().iter().collect::<Vec<_>>(), [1.0]);
    let GrpcValue::List(l) = h.get::<GrpcValue<'_>>("i").unwrap() else { panic!("a list") };
    assert_eq!(l.ints().unwrap().collect::<Vec<_>>(), [5]);
    let GrpcValue::Object(o) = h.get::<GrpcValue<'_>>("o").unwrap() else { panic!("an object") };
    assert_eq!(o.get("inner").unwrap(), Some(GrpcValue::Text("y")));
    assert_eq!(hits.next().unwrap().unwrap().id, "b");
}

#[test]
fn broken_replies() {
    let full = reply();
    let mut replies = Vec::new();
    for cut in (0..full.len()).step_by(3) {
        replies.push(answer(1, &full[..cut]));
    }
    for i in (0..full.len()).step_by(2) {
        let mut b = full.clone();
        b[i] ^= 0x5d;
        replies.push(answer(1, &b));
    }
    let whole = answer(1, &full);
    for cut in (0..whole.len()).step_by(5) {
        replies.push(whole[..cut].to_vec());
    }
    let n = replies.len();
    let port = serve(replies);
    for _ in 0..n {
        let mut g = GrpcConn::connect_config(&config(port)).unwrap();
        read_all(&mut g);
    }
}
