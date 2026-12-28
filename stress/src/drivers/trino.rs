//! Trino, on the tables it makes up itself (`tpch.tiny`) and in memory.
//! Nothing it keeps here outlives a restart, so there is no ledger.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_trino::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_trino);
}

fn config(port: u16) -> Config {
    let mut c: Config = "http://dbio@127.0.0.1/memory/default".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).poll_timeout(IO);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Http(502..=504, _) => Verdict::Down,
        // A query of before the restart, asked for its next page.
        Error::Http(404 | 410, _) => Verdict::Down,
        Error::Db(d) => match d.name.as_str() {
            "SERVER_STARTING_UP" | "SERVER_SHUTTING_DOWN" | "NO_NODES_AVAILABLE" | "CATALOG_UNAVAILABLE" => {
                Verdict::Down
            }
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.ping()
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let sql = match x.rng.below(3) {
        0 => "CREATE TABLE IF NOT EXISTS st_churn (id bigint, note varchar)",
        1 => "DROP TABLE IF EXISTS st_churn",
        _ => "SHOW TABLES",
    };
    c.execute(sql, &()).map(drop)
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let v: i64 = $aw!(c.query_scalar("SELECT ?", &(nonce,)))?;
            same!(v, nonce, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let seed = x.rng.next();
            match x.rng.below(12) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(100_000));
                    let v: String = $aw!(c.query_scalar("SELECT ?", &(s.as_str(),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                1..=6 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [10, 3000, 60_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let sql = "SELECT a * 1000 + b AS i, 'r' || CAST(a * 1000 + b AS VARCHAR) AS s
                               FROM UNNEST(sequence(0, 100)) AS s(a) CROSS JOIN UNNEST(sequence(0, 999)) AS t(b)
                               WHERE a * 1000 + b < ?";
                    let mut rows = $aw!(c.query(sql, &(n,)))?;
                    let (mut count, mut sum) = (0, 0);
                    while count < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        let i: i64 = r.get("i")?;
                        same!(r.get::<&str, _>("s")?, format!("r{i}"), "row");
                        count += 1;
                        sum += i;
                    }
                    if stop == i64::MAX {
                        same!((count, sum), (n, n * (n - 1) / 2), "rows and their sum");
                    }
                }
                7 | 8 => {
                    x.op = "tpch";
                    let id = 1 + x.rng.below(1500) as i64;
                    let sql = "SELECT custkey, name FROM tpch.tiny.customer WHERE custkey = ?";
                    let (k, name): (i64, String) = $aw!(c.query_one(sql, &(id,)))?;
                    same!((k, name), (id, format!("Customer#{id:09}")), "customer");
                }
                9 => {
                    x.op = "refused";
                    let r = match x.rng.below(3) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        1 => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = ?", &(1,))),
                        _ => $aw!(c.execute("SELECT 1 / x FROM UNNEST(sequence(0, 9)) AS t(x)", &())),
                    };
                    match r {
                        Err(Error::Db(e)) if ["SYNTAX_ERROR", "TABLE_NOT_FOUND", "DIVISION_BY_ZERO"].contains(&e.name.as_str()) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                _ => {
                    x.op = "types";
                    let sql = "SELECT ?, CAST(? AS DOUBLE), CAST(NULL AS VARCHAR), true";
                    let n = seed as i64;
                    let v: (i64, f64, Option<String>, bool) = $aw!(c.query_one(sql, &(n, 1.5)))?;
                    same!(v, (n, 1.5, None, true), "values");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_trino);
}
mod k {
    ops!(async; later; dbio_trino::kinetio);
}
