//! Druid, on rows its SQL makes up: what it stores takes minutes to show,
//! and the driver sends it no writes a ledger could follow.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_druid::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_druid);
}

fn config(port: u16) -> Config {
    let mut c: Config = "druid://127.0.0.1".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).read_timeout(IO);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        // Truncated: the broker went away in the middle of its answer.
        Error::Io(_) | Error::Closed | Error::Truncated => Verdict::Net,
        // The router is up, the broker behind it is not yet.
        Error::Db(d) if (500..=504).contains(&d.status) => Verdict::Down,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.query_scalar::<i64, _>("SELECT 1", &()).map(drop)
}

fn churn(c: &mut Conn, _: &mut Ctx) -> Result<(), Error> {
    c.datasources().map(drop)
}

/// `n` thousand rows.
fn rows(n: usize) -> String {
    let list = |n: usize| (0..n).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
    format!(
        "SELECT a.x * 1000 + b.y AS i, 'r' || CAST(a.x * 1000 + b.y AS VARCHAR) AS s \
         FROM UNNEST(ARRAY[{}]) AS a(x) CROSS JOIN UNNEST(ARRAY[{}]) AS b(y)",
        list(n),
        list(1000)
    )
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let n = nonce >> 12;
            let v: i64 = $aw!(c.query_scalar("SELECT ?", &(n,)))?;
            same!(v, n, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let seed = x.rng.next();
            match x.rng.below(10) {
                0 | 1 => {
                    x.op = "echo";
                    let s = text(seed, 1 + x.rng.len(20_000));
                    let v: String = $aw!(c.query_scalar("SELECT ?", &(s.as_str(),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                2..=6 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [1, 3, 40][x.rng.below(3) as usize];
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let mut rows = $aw!(c.query(&rows(n), &()))?;
                    let (mut count, mut sum) = (0, 0);
                    while count < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        let i: i64 = r.get("i")?;
                        same!(r.get::<&str, _>("s")?, format!("r{i}"), "row");
                        count += 1;
                        sum += i;
                    }
                    if stop == i64::MAX {
                        let n = n as i64 * 1000;
                        same!((count, sum), (n, n * (n - 1) / 2), "rows and their sum");
                    }
                }
                7 => {
                    x.op = "refused";
                    let r = match x.rng.below(2) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        _ => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = ?", &(1,))),
                    };
                    match r {
                        Err(Error::Db(e)) if e.status == 400 => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                _ => {
                    x.op = "types";
                    let n = seed as i32 as i64;
                    let v: (i64, f64, bool) = $aw!(c.query_one("SELECT ?, CAST(1.5 AS DOUBLE), TRUE", &(n,)))?;
                    same!(v, (n, 1.5, true), "values");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_druid);
}
mod k {
    ops!(async; later; dbio_druid::kinetio);
}
