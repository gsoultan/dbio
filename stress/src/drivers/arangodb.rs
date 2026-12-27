//! ArangoDB. Its connection opens its socket again by itself, so a
//! dropped one is not the end of it.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_arangodb::{CollectionOptions, Config, Conn, Error, QueryOptions, TransactionOptions, WriteOptions};

pub struct It;

impl Driver for It {
    plumbing!(dbio_arangodb);
}

fn config(port: u16) -> Config {
    let mut c: Config = "arangodb://root:dbio-secret@127.0.0.1".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).read_timeout(IO);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) => match (d.status, d.num) {
            // 401 as it starts, before it has read its users.
            (401 | 503, _) | (_, 30 | 1457 | 21003) => Verdict::Down,
            // A write conflict, a lock timeout.
            (_, 1200 | 18 | 28) => Verdict::Fine,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for t in ["st_ledger", "st_churn"] {
        match c.drop_collection(t) {
            Err(e) if e.is_not_found() => {}
            r => r?,
        }
        c.create_collection(t, &CollectionOptions::default())?;
    }
    c.execute("FOR i IN 0..99 INSERT {_key: TO_STRING(i), id: i, v: i * 3, note: CONCAT('n', i)} INTO st_churn", &())?;
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    match x.rng.below(3) {
        // Not on what the reads filter by: ArangoDB 3.12 itself answers them
        // with nothing, now and then, as such an index comes and goes.
        0 => {
            let body = r#"{"type":"persistent","fields":["v"],"name":"by_v"}"#;
            c.request("POST", "/_api/index?collection=st_churn", body).map(drop)
        }
        1 => match c.request("DELETE", "/_api/index/st_churn/by_v", "") {
            Err(e) if e.is_not_found() => Ok(()),
            r => r.map(drop),
        },
        _ => c.execute("FOR d IN st_churn UPDATE d WITH {extra: RAND()} IN st_churn", &()),
    }
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let n = nonce >> 12; // JSON numbers are doubles past 2^53
            let v: i64 = $aw!(c.query_scalar("RETURN @v", &(("v", n),)))?;
            same!(v, n, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i64;
            let seed = x.rng.next();
            if !c.transaction_id().is_empty() {
                $aw!(c.abort())?;
            }
            let sync = WriteOptions { wait_for_sync: true, ..Default::default() };
            match x.rng.below(16) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(1 << 20));
                    let v: String = $aw!(c.query_scalar("RETURN @s", &(("s", s.as_str()),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                1..=4 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [10, 1500, 20_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let opts = QueryOptions { batch_size: [50, 1000][x.rng.below(2) as usize].max(n as u32 / 20), ..Default::default() };
                    let mut rows = $aw!(c.query_with("FOR i IN 1..@n RETURN {i, s: CONCAT('r', i)}", &(("n", n),), &opts))?;
                    let mut i = 0;
                    while i < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        i += 1;
                        same!(r.get::<i64, _>("i")?, i, "i");
                        same!(r.get::<&str, _>("s")?, format!("r{i}"), "row");
                    }
                    if stop == i64::MAX {
                        same!(i, n, "rows");
                    }
                }
                5 | 6 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let doc = format!(r#"{{"w":{w},"seq":{seq},"body":"{}"}}"#, "b".repeat(x.rng.len(5000)));
                    $aw!(c.create_document("st_ledger", &doc, &sync))?;
                    x.acked = seq;
                }
                7..=9 => {
                    x.op = "transaction";
                    let keep = x.rng.below(2) == 0;
                    let seq = if keep { x.tried + 1 } else { -1 };
                    if keep {
                        x.tried = seq;
                    }
                    let opts = TransactionOptions { write: &["st_ledger"], wait_for_sync: true, ..Default::default() };
                    $aw!(c.begin_transaction(&opts))?;
                    let r = $aw!(c.create_document("st_ledger", &format!(r#"{{"w":{w},"seq":{seq}}}"#), &sync)).map(|_| ());
                    if let Err(e) = r {
                        let _ = $aw!(c.abort());
                        return Err(e.into());
                    }
                    if keep {
                        $aw!(c.commit())?;
                        x.acked = seq;
                    } else if x.rng.below(2) == 0 {
                        $aw!(c.abort())?;
                    } else {
                        // Left open: the pool must not lend it on like this.
                        return Ok(());
                    }
                }
                10 | 11 => {
                    x.op = "ledger";
                    let sql = "LET s = (FOR d IN st_ledger FILTER d.w == @w RETURN d.seq) RETURN {max: MAX(s), min: MIN(s)}";
                    let (max, min): (Option<i64>, Option<i64>) = {
                        let mut rows = $aw!(c.query(sql, &(("w", w),)))?;
                        let Some(r) = $aw!(rows.next())? else { wrong!("no row") };
                        (r.get("max")?, r.get("min")?)
                    };
                    let max = max.unwrap_or(0);
                    if min.unwrap_or(0) < 0 {
                        wrong!("an aborted document is there");
                    }
                    if max < x.acked || max > x.tried {
                        wrong!("the ledger ends at {max}, acknowledged {}, tried {}", x.acked, x.tried);
                    }
                    $aw!(c.execute("FOR d IN st_ledger FILTER d.w == @w AND d.seq < @m REMOVE d IN st_ledger", &(("w", w), ("m", max - 20))))?;
                }
                12 => {
                    x.op = "refused";
                    let r = match x.rng.below(3) {
                        0 => $aw!(c.execute("RETUR 1", &())),
                        1 => $aw!(c.read_document("st_churn", "nope")).map(|_| ()),
                        _ => $aw!(c.execute("RETURN @missing", &())),
                    };
                    match r {
                        Err(Error::Db(e)) if [1501, 1202, 1551].contains(&e.num) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                _ => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i64;
                    let mut rows = $aw!(c.query("FOR d IN st_churn FILTER d.id == @id RETURN d", &(("id", id),)))?;
                    let Some(r) = $aw!(rows.next())? else { wrong!("no document {id}") };
                    same!(r.get::<i64, _>("v")?, id * 3, "v");
                    same!(r.get::<&str, _>("note")?, format!("n{id}"), "note");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_arangodb);
}
mod k {
    ops!(async; later; dbio_arangodb::kinetio);
}
