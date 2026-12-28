//! Qdrant.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_qdrant::{
    CollectionConfig, Condition, Config, Conn, Distance, Error, FieldType, Filter, Point, PointId, Range, Search,
    Value, VectorParams,
};

pub struct It;

impl Driver for It {
    plumbing!(dbio_qdrant);
}

const POINTS: u64 = 1000;

fn config(port: u16) -> Config {
    let mut c: Config = "qdrant://dbio-key@127.0.0.1".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).read_timeout(IO);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        // Cancelled, unavailable: it shuts down.
        Error::Db(d) if [1, 14].contains(&d.code) => Verdict::Down,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for name in ["st_ledger", "st_churn"] {
        if c.collection_exists(name)? {
            c.delete_collection(name)?;
        }
        let vectors = Some(VectorParams { size: 4, distance: Distance::Euclid, ..Default::default() });
        c.create_collection(&CollectionConfig { name, vectors, ..Default::default() })?;
    }
    let vectors: Vec<[f32; 4]> = (0..POINTS).map(|i| [i as f32, 0.0, 1.0, 0.0]).collect();
    let notes: Vec<String> = (0..POINTS).map(|i| format!("n{i}")).collect();
    let payloads: Vec<_> = (0..POINTS as usize)
        .map(|i| [("v", Value::Int(i as i64 * 3)), ("note", Value::from(notes[i].as_str()))])
        .collect();
    let points: Vec<_> = (0..POINTS as usize)
        .map(|i| Point { id: PointId::Num(i as u64), vector: &vectors[i], payload: &payloads[i], ..Default::default() })
        .collect();
    c.upsert("st_churn", &points, true).map(drop)
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    match x.rng.below(2) {
        0 => c.create_field_index("st_churn", "v", FieldType::Integer).map(drop),
        _ => {
            let id = x.rng.below(POINTS);
            let note = format!("n{id}");
            let payload = [("v", Value::Int(id as i64 * 3)), ("note", Value::from(note.as_str()))];
            let p =
                Point { id: id.into(), vector: &[id as f32, 0.0, 1.0, 0.0], payload: &payload, ..Default::default() };
            c.upsert("st_churn", &[p], true).map(drop)
        }
    }
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let id = nonce as u64 % POINTS;
            let mut got = $aw!(c.get("st_churn", &[id.into()], false))?;
            let Some(p) = got.next()? else { wrong!("no point {id}") };
            same!(p.get::<i64>("v")?, id as i64 * 3, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i64;
            let seed = x.rng.next();
            let point = |seq: i64| (w as u64) << 32 | seq as u64;
            match x.rng.below(16) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(200_000));
                    let id = PointId::Num(1 << 60 | w as u64);
                    let payload = [("w", Value::Int(-1)), ("s", Value::from(s.as_str()))];
                    let p = Point { id, vector: &[1.0; 4], payload: &payload, ..Default::default() };
                    $aw!(c.upsert("st_ledger", &[p], true))?;
                    let mut got = $aw!(c.get("st_ledger", &[id], false))?;
                    let Some(p) = got.next()? else { wrong!("the point is gone") };
                    same!(p.get::<&str>("s")?, s, "text of {}", s.len());
                }
                1..=4 => {
                    x.op = "search";
                    let id = 5 + x.rng.below(POINTS - 10);
                    let s = Search { vector: &[id as f32, 0.0, 1.0, 0.0], limit: 3, with_payload: true, exact: true, ..Default::default() };
                    let mut hits = $aw!(c.search("st_churn", &s))?;
                    let mut n = 0;
                    while let Some(h) = hits.next()? {
                        let PointId::Num(got) = h.id else { wrong!("an id of {:?}", h.id) };
                        if got.abs_diff(id) > 1 {
                            wrong!("{got} is not next to {id}");
                        }
                        same!(h.get::<i64>("v")?, got as i64 * 3, "v");
                        same!(h.get::<&str>("note")?, format!("n{got}"), "note");
                        n += 1;
                    }
                    same!(n, 3, "hits");
                }
                5 | 6 => {
                    x.op = "scroll";
                    let (mut seen, mut offset) = (0, None);
                    loop {
                        let mut page = $aw!(c.scroll("st_churn", None, offset.map(PointId::Num), 300, x.rng.below(2) == 0))?;
                        while let Some(p) = page.next()? {
                            same!(p.id, PointId::Num(seen), "id");
                            seen += 1;
                        }
                        match page.next_offset() {
                            Some(PointId::Num(n)) => offset = Some(n),
                            _ => break,
                        }
                    }
                    same!(seen, POINTS, "points");
                }
                7..=10 => {
                    x.op = "write";
                    let n = 1 + [0, 0, 300][x.rng.below(3) as usize];
                    let first = x.tried + 1;
                    x.tried += n;
                    let payloads: Vec<_> = (first..first + n).map(|s| [("w", Value::Int(w)), ("seq", Value::Int(s))]).collect();
                    let points: Vec<_> = payloads.iter().zip(first..)
                        .map(|(p, s)| Point { id: point(s).into(), vector: &[1.0; 4], payload: p, ..Default::default() })
                        .collect();
                    $aw!(c.upsert("st_ledger", &points, true))?;
                    x.acked = first + n - 1;
                }
                11 | 12 => {
                    x.op = "ledger";
                    if x.acked == 0 {
                        return Ok(());
                    }
                    let ids = [point(x.acked).into(), point(x.tried + 1).into()];
                    let mut got = $aw!(c.get("st_ledger", &ids, false))?;
                    let Some(p) = got.next()? else { wrong!("acknowledged {} is gone", x.acked) };
                    same!((p.get::<i64>("w")?, p.get::<i64>("seq")?), (w, x.acked), "the point");
                    if got.next()?.is_some() {
                        wrong!("a point not written is there");
                    }
                    let old = [Condition::int("w", w), Condition::range("seq", Range { lt: Some((x.acked - 500) as f64), ..Default::default() })];
                    $aw!(c.delete_where("st_ledger", &Filter { must: &old, ..Default::default() }, false))?;
                }
                13 => {
                    x.op = "refused";
                    let r = match x.rng.below(2) {
                        0 => $aw!(c.count("st_nowhere", None, true)).map(|_| ()),
                        _ => $aw!(c.upsert("st_churn", &[Point { id: 5.into(), vector: &[1.0], ..Default::default() }], true)).map(|_| ()),
                    };
                    match r {
                        Err(Error::Db(e)) if [3, 5].contains(&e.code) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad request succeeded"),
                    }
                }
                _ => {
                    x.op = "count";
                    same!($aw!(c.count("st_churn", None, true))?, POINTS, "points");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_qdrant);
}
mod k {
    ops!(async; later; dbio_qdrant::kinetio);
}
