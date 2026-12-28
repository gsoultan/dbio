//! Hive. A write takes it seconds, so few of the operations are one.

use crate::lab::{CONNECT, Ctx, Done, Driver, Verdict};
use crate::rng::text;
use dbio_hive::{Config, Conn, Error};
use std::time::Duration;

/// Hive compiles one statement at a time, so a plain query can wait for
/// seconds behind the others.
const IO: Duration = Duration::from_secs(15);

pub struct It;

impl Driver for It {
    plumbing!(dbio_hive);
}

fn config(port: u16) -> Config {
    let mut c: Config = "hive://127.0.0.1/default".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).io_timeout(Some(IO)).fetch_size(500);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) if d.message.contains("shut down") || d.message.contains("SessionHandle") => Verdict::Down,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.execute("DROP TABLE IF EXISTS st_churn", &())?;
    c.execute("CREATE TABLE st_churn (id INT, note STRING)", &())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    match x.rng.below(2) {
        0 => c.execute("CREATE TABLE IF NOT EXISTS st_churn2 (id INT)", &()),
        _ => c.execute("DROP TABLE IF EXISTS st_churn2", &()),
    }
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let v: i64 = $aw!(c.query_scalar("SELECT CAST(? AS BIGINT)", &(nonce,)))?;
            same!(v, nonce, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let seed = x.rng.next();
            match x.rng.below(10) {
                0 | 1 => {
                    x.op = "echo";
                    // One row is one line of text to Hive.
                    let s = text(seed, x.rng.len(20_000)).replace(['\n', '\r', '\0'], " ");
                    let v: String = $aw!(c.query_scalar("SELECT ?", &(s.as_str(),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                2..=6 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [10, 800, 20_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let sql = "SELECT pos, concat('r', cast(pos AS STRING)) s
                               FROM (SELECT posexplode(split(space(?), ' ')) AS (pos, v)) t";
                    let mut rows = $aw!(c.query(sql, &(n - 1,)))?;
                    let mut i = 0;
                    while i < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        same!(r.get::<i64, _>(0)?, i, "pos");
                        same!(r.get::<&str, _>(1)?, format!("r{i}"), "row");
                        i += 1;
                    }
                    if stop == i64::MAX {
                        same!(i, n, "rows");
                    }
                }
                7 => {
                    x.op = "refused";
                    let r = match x.rng.below(2) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        _ => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = ?", &(1,))),
                    };
                    match r {
                        Err(Error::Db(e)) if e.code > 0 => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                _ => {
                    x.op = "churned";
                    let mut rows = $aw!(c.query("SELECT id, note FROM st_churn", &()))?;
                    if $aw!(rows.next())?.is_some() {
                        wrong!("a row in an empty table");
                    }
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_hive);
}
mod k {
    ops!(async; later; dbio_hive::kinetio);
}
