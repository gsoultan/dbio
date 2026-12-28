//! MongoDB, a replica set of one, with majority writes: what is
//! acknowledged survives a kill.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_mongo::bson::Doc;
use dbio_mongo::{Config, Conn, Error, FindOptions, Labels, UpdateOptions, W, doc};

pub struct It;

impl Driver for It {
    plumbing!(dbio_mongo);
}

const DB: &str = "dbio_test";

fn config(port: u16) -> Config {
    let mut c: Config = "mongodb://dbio:dbio@127.0.0.1/dbio_test?authSource=admin".parse().expect("a config");
    c.host("127.0.0.1", port)
        .direct_connection(true)
        .write_concern(Some(W::Majority), Some(true), None)
        .connect_timeout(CONNECT)
        .server_selection_timeout(CONNECT)
        .io_timeout(Some(IO));
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        _ => match e.code() {
            // Not the primary yet, or no longer; starting or stopping.
            Some(10107 | 13435 | 11600 | 11602 | 189 | 91 | 13436 | 18 | 211 | 74 | 246 | 134 | 75 | 11601) => {
                Verdict::Down
            }
            // A write conflict, a cursor its restarted server forgot, a
            // collection changed under a scan.
            Some(112 | 43 | 175 | 251 | 24) => Verdict::Fine,
            _ if e.has_label(Labels::TRANSIENT_TRANSACTION_ERROR) => Verdict::Fine,
            _ => Verdict::Bad,
        },
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for t in ["st_ledger", "st_churn", "st_rows", "st_large"] {
        c.collection(DB, t).drop()?;
    }
    c.run_command(DB, &doc! { "create": "st_ledger" })?;
    let rows: Vec<_> = (0..5000).map(|i| doc! { "_id": i, "s": format!("r{i}"), "k": i % 10 }).collect();
    c.collection(DB, "st_rows").insert_many(&rows)?;
    let rows: Vec<_> = (0..100).map(|i| doc! { "_id": i, "v": i * 3 }).collect();
    c.collection(DB, "st_churn").insert_many(&rows)?;
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let mut t = c.collection(DB, "st_churn");
    match x.rng.below(4) {
        0 => t.create_index("v_1", &doc! { "v": 1 }, false),
        1 => match c.run_command(DB, &doc! { "dropIndexes": "st_churn", "index": "v_1" }) {
            Err(e) if e.code() == Some(27) => Ok(()),
            r => r.map(drop),
        },
        2 => t.update_many(&doc! {}, &doc! { "$set": { "extra": text(x.rng.next(), 300) } }).map(drop),
        _ => t.update_many(&doc! {}, &doc! { "$unset": { "extra": "" } }).map(drop),
    }
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let n: i64 = {
                let cmd = doc! { "aggregate": 1, "pipeline": [{ "$documents": [{ "n": nonce }] }], "cursor": {} };
                let mut cur = $aw!(c.run_cursor(DB, &cmd))?;
                let Some(d) = $aw!(cur.next())? else { wrong!("no answer") };
                d.get("n")?
            };
            same!(n, nonce, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i32;
            let seed = x.rng.next();
            match x.rng.below(16) {
                0 => {
                    x.op = "large";
                    let s = text(seed, x.rng.len(3 << 20));
                    let mut t = c.collection(DB, "st_large");
                    let opts = UpdateOptions { upsert: true, ..Default::default() };
                    $aw!(t.replace_one_with(&doc! { "_id": w }, &doc! { "s": s.as_str() }, &opts))?;
                    let Some(d) = $aw!(t.find_one(&doc! { "_id": w }))? else { wrong!("no document") };
                    same!(d.get::<&str>("s")?, s, "text of {}", s.len());
                }
                1..=4 => {
                    x.op = if x.rng.below(3) == 0 { "cursor left" } else { "cursor" };
                    let n = x.rng.below(5000) as i32;
                    let stop = if x.op == "cursor" { n } else { x.rng.below(300) as i32 };
                    let sort = doc! { "_id": 1 };
                    let opts = FindOptions { sort: Some(&sort), batch_size: [2, 101, 1000][x.rng.below(3) as usize].max(n as u32 / 50), ..Default::default() };
                    let mut t = c.collection(DB, "st_rows");
                    let mut cur = $aw!(t.find_with(&doc! { "_id": { "$lt": n } }, &opts))?;
                    let mut i = 0;
                    while i < stop || stop == n {
                        let Some(d) = $aw!(cur.next())? else { break };
                        same!(d.get::<i32>("_id")?, i, "_id");
                        same!(d.get::<&str>("s")?, format!("r{i}"), "row");
                        i += 1;
                    }
                    if stop == n {
                        same!(i, n, "rows");
                    }
                }
                5..=7 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = text(seq as u64, x.rng.len(20_000));
                    $aw!(c.collection(DB, "st_ledger").insert_one(&doc! { "w": w, "seq": seq, "body": body }))?;
                    x.acked = seq;
                }
                8 => {
                    x.op = "insert many";
                    let n = 1 + x.rng.below(500) as i64;
                    let first = x.tried + 1;
                    x.tried += n;
                    let docs: Vec<_> = (first..first + n).map(|seq| doc! { "w": w, "seq": seq }).collect();
                    let got = $aw!(c.collection(DB, "st_ledger").insert_many(&docs))?;
                    x.acked = first + n - 1;
                    same!(got, n as u64, "inserted");
                }
                9 | 10 => {
                    x.op = "transaction";
                    let keep = x.rng.below(2) == 0;
                    let mut tx = c.transaction()?;
                    let seq = if keep { x.tried + 1 } else { -1 };
                    if keep {
                        x.tried = seq;
                    }
                    $aw!(tx.collection(DB, "st_ledger").insert_one(&doc! { "w": w, "seq": seq }))?;
                    let n = $aw!(tx.collection(DB, "st_ledger").count(&doc! { "w": w, "seq": seq }))?;
                    same!(n, 1, "rows in the transaction");
                    if keep {
                        $aw!(tx.commit())?;
                        x.acked = seq;
                    } else if x.rng.below(2) == 0 {
                        $aw!(tx.abort())?;
                    }
                }
                11 | 12 => {
                    x.op = "ledger";
                    let sort = doc! { "seq": -1 };
                    let opts = FindOptions { sort: Some(&sort), ..Default::default() };
                    let mut t = c.collection(DB, "st_ledger");
                    let max: i64 = match $aw!(t.find_one_with(&doc! { "w": w }, &opts))? {
                        Some(d) => d.get("seq")?,
                        None => 0,
                    };
                    if max < x.acked || max > x.tried {
                        wrong!("the ledger ends at {max}, acknowledged {}, tried {}", x.acked, x.tried);
                    }
                    same!($aw!(t.count(&doc! { "w": w, "seq": { "$lt": 0 } }))?, 0, "aborted rows");
                    $aw!(t.delete_many(&doc! { "w": w, "seq": { "$lt": max - 20 } }))?;
                }
                13 => {
                    x.op = "refused";
                    let r: Result<(), Error> = match x.rng.below(3) {
                        0 => $aw!(c.run_command(DB, &doc! { "noSuchCommand": 1 })).map(|_: Doc<'_>| ()),
                        1 => $aw!(c.collection(DB, "st_churn").insert_one(&doc! { "_id": 1 })),
                        _ => $aw!(c.collection(DB, "st_churn").find_one(&doc! { "$nope": 1 })).map(|_| ()),
                    };
                    match r {
                        Err(e) if [Some(59), Some(11000), Some(2)].contains(&e.code()) => {}
                        Err(e) => return Err(e.into()),
                        Ok(()) => wrong!("a bad command succeeded"),
                    }
                }
                _ => {
                    x.op = "churned";
                    let i = x.rng.below(100) as i32;
                    let mut t = c.collection(DB, "st_churn");
                    let Some(d) = $aw!(t.find_one(&doc! { "v": i * 3 }))? else { wrong!("no document {i}") };
                    same!(d.get::<i32>("_id")?, i, "_id");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_mongo);
}
mod k {
    ops!(async; later; dbio_mongo::kinetio);
}
