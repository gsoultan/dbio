//! CockroachDB, through the PostgreSQL driver: its schema changes go on in
//! the background while statements of both versions run.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_postgres::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_postgres);
}

fn config(port: u16) -> Config {
    let mut c: Config = "postgres://root@127.0.0.1/defaultdb?sslmode=disable".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(CONNECT).io_timeout(Some(IO)).statement_cache_capacity(super::cache());
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) => match d.code.as_str() {
            "57P01" | "57P02" | "57P03" | "53300" | "58C01" => Verdict::Down,
            // Retry: two transactions, or a schema change under one.
            "40001" | "40P01" | "40003" => Verdict::Fine,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.batch_execute("DROP TABLE IF EXISTS st_ledger, st_churn")?;
    c.batch_execute("CREATE TABLE st_ledger (w int4, seq int8, body text, PRIMARY KEY (w, seq))")?;
    c.batch_execute("CREATE TABLE st_churn (id int4 PRIMARY KEY, v int8, note text)")?;
    c.batch_execute("INSERT INTO st_churn SELECT g, g * 3, 'n' || g::text FROM generate_series(0, 99) g")
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    c.batch_execute(match x.rng.below(4) {
        0 => "ALTER TABLE st_churn ADD COLUMN IF NOT EXISTS extra bytes DEFAULT 'zz'",
        1 => "ALTER TABLE st_churn DROP COLUMN IF EXISTS extra",
        2 => "CREATE INDEX IF NOT EXISTS st_churn_v ON st_churn (v)",
        _ => "DROP INDEX IF EXISTS st_churn_v",
    })
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let v: i64 = $aw!(c.query_scalar("SELECT $1::int8", &(nonce,)))?;
            same!(v, nonce, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i32;
            let seed = x.rng.next();
            match x.rng.below(14) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(1 << 20));
                    let v: String = $aw!(c.query_scalar("SELECT $1::text", &(s.as_str(),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                1..=3 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [10, 3000, 50_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let mut rows = $aw!(c.query("SELECT g, 'r' || g::text FROM generate_series(1, $1::int8) g", &(n,)))?;
                    let mut i = 0;
                    while i < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        i += 1;
                        same!(r.get::<i64, _>(0)?, i, "row");
                        same!(r.get::<&str, _>(1)?, format!("r{i}"), "row text");
                    }
                    if stop == i64::MAX {
                        same!(i, n, "rows");
                    }
                }
                4 | 5 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = text(seq as u64, x.rng.len(20_000));
                    $aw!(c.execute("INSERT INTO st_ledger VALUES ($1, $2, $3)", &(w, seq, body.as_str())))?;
                    x.acked = seq;
                }
                6 | 7 => {
                    x.op = "transaction";
                    let keep = x.rng.below(2) == 0;
                    let seq = if keep { x.tried + 1 } else { -1 };
                    if keep {
                        x.tried = seq;
                    }
                    let mut tx = $aw!(c.transaction())?;
                    $aw!(tx.execute("INSERT INTO st_ledger VALUES ($1, $2, 'tx')", &(w, seq)))?;
                    if keep {
                        $aw!(tx.commit())?;
                        x.acked = seq;
                    } else if x.rng.below(2) == 0 {
                        $aw!(tx.rollback())?;
                    }
                }
                8 | 9 => {
                    x.op = "ledger";
                    let (max, never): (Option<i64>, i64) = $aw!(c.query_one(
                        "SELECT max(seq), count(*) FILTER (WHERE seq < 0) FROM st_ledger WHERE w = $1", &(w,)))?;
                    same!(never, 0, "rolled back rows");
                    let max = max.unwrap_or(0);
                    if max < x.acked || max > x.tried {
                        wrong!("the ledger ends at {max}, acknowledged {}, tried {}", x.acked, x.tried);
                    }
                    $aw!(c.execute("DELETE FROM st_ledger WHERE w = $1 AND seq < $2", &(w, max - 20)))?;
                }
                10 => {
                    x.op = "pipeline";
                    let n = 1 + x.rng.below(60) as i64;
                    let mut b = c.pipeline();
                    for i in 0..n {
                        $aw!(b.add("SELECT $1::int8, repeat('p', $2)", &(i, i * 37 % 900)));
                    }
                    let mut r = $aw!(b.send())?;
                    for i in 0..n {
                        let (v, s): (i64, String) = $aw!(r.query_one())?;
                        same!((v, s.len() as i64), (i, i * 37 % 900), "pipeline {i} of {n}");
                    }
                }
                11 => {
                    x.op = "refused";
                    let sql = ["SELECT 1 / 0", "SELEC 1", "SELECT * FROM st_nowhere", "INSERT INTO st_churn (id) VALUES (1)"]
                        [x.rng.below(4) as usize];
                    match $aw!(c.execute(sql, &())) {
                        Err(Error::Db(e)) if ["22012", "42601", "42P01", "23505"].contains(&e.code.as_str()) => {}
                        Ok(_) => wrong!("{sql} succeeded"),
                        Err(e) => return Err(e.into()),
                    }
                }
                _ => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i32;
                    let mut rows = $aw!(c.query("SELECT * FROM st_churn WHERE id = $1", &(id,)))?;
                    let Some(r) = $aw!(rows.next())? else { wrong!("no row {id}") };
                    same!(r.get::<i32, _>("id")?, id, "id");
                    same!(r.get::<i64, _>("v")?, id as i64 * 3, "v");
                    same!(r.get::<&str, _>("note")?, format!("n{id}"), "note");
                    if $aw!(rows.next())?.is_some() {
                        wrong!("two rows {id}");
                    }
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_postgres);
}
mod k {
    ops!(async; later; dbio_postgres::kinetio);
}
