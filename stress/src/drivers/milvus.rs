//! Milvus. It takes a minute or more to come back from a restart.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_milvus::{
    CollectionOptions, Column, Config, Conn, ConsistencyLevel, DataType, Error, Field, Id, Index, Query, Schema, Search,
};

pub struct It;

impl Driver for It {
    plumbing!(dbio_milvus);
}

const ROWS: i64 = 1000;

fn config(port: u16) -> Config {
    let mut c: Config = "milvus://root:Milvus@127.0.0.1".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).read_timeout(IO * 3);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        // Unavailable; not loaded yet; a channel or node not found yet.
        Error::Db(d) if d.retriable || d.reason.contains("not ready") || d.reason.contains("not loaded") => {
            Verdict::Down
        }
        Error::Db(d) if [1, 2, 4, 14].contains(&d.code) || [101, 503, 901].contains(&d.code) => Verdict::Down,
        // Flushes are limited to one every ten seconds.
        Error::Db(d) if d.code == 8 => Verdict::Fine,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    let fields = [
        Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
        Field { name: "s", data_type: DataType::VARCHAR, max_length: 65535, ..Default::default() },
        Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
    ];
    let strong = CollectionOptions { shards: 1, consistency: ConsistencyLevel::STRONG, properties: &[] };
    for name in ["st_ledger", "st_docs"] {
        if c.has_collection(name)? {
            c.drop_collection(name)?;
        }
        c.create_collection(&Schema { name, fields: &fields, ..Default::default() }, &strong)?;
        c.create_index(name, "v", &Index { metric: "L2", index_type: "FLAT", ..Default::default() })?;
        c.load_collection(name)?;
    }
    let ids: Vec<i64> = (0..ROWS).collect();
    let notes: Vec<String> = ids.iter().map(|i| format!("n{i}")).collect();
    let notes: Vec<&str> = notes.iter().map(String::as_str).collect();
    let v: Vec<f32> = ids.iter().flat_map(|&i| [i as f32, 1.0]).collect();
    c.insert(
        "st_docs",
        "",
        &[Column::int64("id", &ids), Column::varchar("s", &notes), Column::float_vector("v", 2, &v)],
    )
    .map(drop)
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    match x.rng.below(2) {
        0 => c.flush(&["st_ledger"]),
        _ => {
            let i = x.rng.below(ROWS as u64) as i64;
            let (ids, note, v) = ([i], format!("n{i}"), [i as f32, 1.0]);
            let notes = [note.as_str()];
            let cols = [Column::int64("id", &ids), Column::varchar("s", &notes), Column::float_vector("v", 2, &v)];
            c.upsert("st_docs", "", &cols).map(drop)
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
            let id = nonce.rem_euclid(ROWS);
            let q = Query { filter: &format!("id == {id}"), output_fields: &["s"], ..Default::default() };
            let r = $aw!(c.query("st_docs", &q))?;
            same!(r.len(), 1, "rows of {id}");
            same!(r.row(0).get::<&str>("s")?, format!("n{id}"), "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i64;
            let seed = x.rng.next();
            let key = |seq: i64| w << 32 | seq;
            match x.rng.below(14) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(60_000));
                    let id = -1 - w;
                    let (ids, texts) = ([id], [s.as_str()]);
                    let cols = [Column::int64("id", &ids), Column::varchar("s", &texts), Column::float_vector("v", 2, &[0.0; 2])];
                    $aw!(c.upsert("st_ledger", "", &cols))?;
                    let q = Query { filter: &format!("id == {id}"), output_fields: &["s"], ..Default::default() };
                    let r = $aw!(c.query("st_ledger", &q))?;
                    same!(r.len(), 1, "rows");
                    same!(r.row(0).get::<&str>("s")?, s, "text of {}", s.len());
                }
                1..=5 => {
                    x.op = "search";
                    let id = 5 + x.rng.below(ROWS as u64 - 10) as i64;
                    let v: &[f32] = &[id as f32, 1.0];
                    let s = Search { vectors: &[v], limit: 3, output_fields: &["s"], ..Default::default() };
                    let mut hits = $aw!(c.search("st_docs", &s))?;
                    same!(hits.len(), 3, "hits");
                    while let Some(h) = hits.next() {
                        let Id::Int(got) = h.id else { wrong!("an id of {:?}", h.id) };
                        if got.abs_diff(id) > 1 {
                            wrong!("{got} is not next to {id}");
                        }
                        same!(h.fields.get::<&str>("s")?, format!("n{got}"), "s");
                    }
                }
                6..=8 => {
                    x.op = "write";
                    let n = 1 + [0, 0, 300][x.rng.below(3) as usize];
                    let first = x.tried + 1;
                    x.tried += n;
                    let ids: Vec<i64> = (first..first + n).map(key).collect();
                    let s = vec!["ledger"; n as usize];
                    let v = vec![9.0; 2 * n as usize];
                    let m = $aw!(c.insert("st_ledger", "",
                        &[Column::int64("id", &ids), Column::varchar("s", &s), Column::float_vector("v", 2, &v)]))?;
                    same!(m.count, n, "rows written");
                    x.acked = first + n - 1;
                }
                9 | 10 => {
                    x.op = "ledger";
                    if x.acked == 0 {
                        return Ok(());
                    }
                    let f = format!("id in [{}, {}]", key(x.acked), key(x.tried + 1));
                    let r = $aw!(c.query("st_ledger", &Query { filter: &f, output_fields: &["id"], ..Default::default() }))?;
                    same!(r.len(), 1, "rows of the ledger");
                    same!(r.row(0).get::<i64>("id")?, key(x.acked), "the row acknowledged");
                }
                11 => {
                    x.op = "refused";
                    let r = match x.rng.below(2) {
                        0 => $aw!(c.query("st_docs", &Query { filter: "id >>> 1", ..Default::default() })).map(|_| ()),
                        _ => $aw!(c.query("st_nowhere", &Query { filter: "id > 1", ..Default::default() })).map(|_| ()),
                    };
                    match r {
                        Err(Error::Db(e)) if [100, 1100].contains(&e.code) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad request succeeded"),
                    }
                }
                _ => {
                    x.op = "count";
                    let r = $aw!(c.query("st_docs", &Query { output_fields: &["count(*)"], ..Default::default() }))?;
                    same!(r.row(0).get::<i64>("count(*)")?, ROWS, "rows");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_milvus);
}
mod k {
    ops!(async; later; dbio_milvus::kinetio);
}
