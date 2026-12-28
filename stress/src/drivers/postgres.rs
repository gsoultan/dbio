//! PostgreSQL.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_postgres::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_postgres);
}

fn config(port: u16) -> Config {
    let mut c: Config = "postgres://dbio:dbio@127.0.0.1/dbio_test?sslmode=disable".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(CONNECT).io_timeout(Some(IO)).statement_cache_capacity(super::cache());
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) => match d.code.as_str() {
            "57P01" | "57P02" | "57P03" | "53300" => Verdict::Down,
            "40001" | "40P01" => Verdict::Fine,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.batch_execute(
        "DROP TABLE IF EXISTS st_ledger, st_churn, st_copy;
         CREATE TABLE st_ledger (w int4, seq int8, body text, PRIMARY KEY (w, seq));
         CREATE TABLE st_copy (w int4, n int4, body text);
         CREATE TABLE st_churn (id int4 PRIMARY KEY, v int4, note text);
         INSERT INTO st_churn SELECT g, g * 3, 'n' || g FROM generate_series(0, 99) g;",
    )
}

/// The churned table's `v` is always three times its `id` and its `note`
/// `n` and the `id`, whatever their types and wherever they stand.
fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let ty = ["int4", "int8", "text", "numeric", "float8", "varchar(20)"][x.rng.below(6) as usize];
    let sql = match x.rng.below(8) {
        0..=2 => format!("ALTER TABLE st_churn ALTER COLUMN v TYPE {ty} USING v::text::numeric::{ty}"),
        3 => {
            "ALTER TABLE st_churn DROP COLUMN IF EXISTS extra; ALTER TABLE st_churn ADD COLUMN extra bytea DEFAULT 'zz'"
                .into()
        }
        4 => "ALTER TABLE st_churn DROP COLUMN IF EXISTS extra".into(),
        5 => "ANALYZE st_churn".into(),
        6 => "BEGIN; ALTER TABLE st_churn RENAME TO st_old;
              CREATE TABLE st_churn (note text, v int8, id int4 PRIMARY KEY);
              INSERT INTO st_churn (id, v, note) SELECT id, v::text::numeric::int8, note FROM st_old;
              DROP TABLE st_old; COMMIT"
            .into(),
        _ => "DELETE FROM st_copy".into(),
    };
    c.batch_execute(&sql)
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
            match x.rng.below(18) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(3 << 20));
                    let n = seed as i64;
                    let (a, b): (i64, String) = $aw!(c.query_one("SELECT $1::int8, $2::text", &(n, s.as_str())))?;
                    same!(a, n, "number");
                    same!(b, s, "text of {}", s.len());
                }
                1 | 2 => {
                    x.op = "rows";
                    let n = x.rng.below(3000) as i32;
                    let mut rows = $aw!(c.query("SELECT g, 'r' || g, repeat('y', g % 50) FROM generate_series(1, $1) g", &(n,)))?;
                    let mut i = 0;
                    while let Some(r) = $aw!(rows.next())? {
                        i += 1;
                        same!(r.get::<i32, _>(0)?, i, "row");
                        same!(r.get::<&str, _>(1)?, format!("r{i}"), "row text");
                        same!(r.get::<&str, _>(2)?.len(), i as usize % 50, "row pad");
                    }
                    same!(i, n, "rows");
                }
                3 => {
                    x.op = "rows left";
                    let n = [5, 500, 60_000][x.rng.below(3) as usize];
                    let read = x.rng.below(20);
                    let mut rows = $aw!(c.query("SELECT g, 'r' || g FROM generate_series(1, $1) g", &(n,)))?;
                    for i in 0..read {
                        match $aw!(rows.next())? {
                            Some(r) => same!(r.get::<i32, _>(0)?, i as i32 + 1, "row"),
                            None => break,
                        }
                    }
                }
                4 | 5 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = text(seq as u64, x.rng.len(100_000));
                    let n = $aw!(c.execute("INSERT INTO st_ledger VALUES ($1, $2, $3)", &(w, seq, body.as_str())))?;
                    x.acked = seq;
                    same!(n, 1, "inserted");
                }
                6 => {
                    x.op = "transaction";
                    let mut tx = $aw!(c.transaction())?;
                    let n = 1 + x.rng.below(5) as i64;
                    let first = x.tried + 1;
                    x.tried += n;
                    for seq in first..first + n {
                        $aw!(tx.execute("INSERT INTO st_ledger VALUES ($1, $2, 'tx')", &(w, seq)))?;
                    }
                    if x.rng.below(3) == 0 {
                        let mut sp = $aw!(tx.savepoint())?;
                        $aw!(sp.execute("INSERT INTO st_ledger VALUES ($1, $2, 'never')", &(w, -1i64)))?;
                        if x.rng.below(2) == 0 {
                            $aw!(sp.rollback())?;
                        }
                    }
                    let got: i64 = $aw!(tx.query_scalar("SELECT count(*) FROM st_ledger WHERE w = $1 AND seq >= $2", &(w, first)))?;
                    same!(got, n, "rows in the transaction");
                    $aw!(tx.commit())?;
                    x.acked = first + n - 1;
                }
                7 => {
                    x.op = "rollback";
                    let mut tx = $aw!(c.transaction())?;
                    $aw!(tx.execute("INSERT INTO st_ledger VALUES ($1, $2, 'never')", &(w, -2i64)))?;
                    if x.rng.below(2) == 0 {
                        $aw!(tx.rollback())?;
                    }
                }
                8 | 9 => {
                    x.op = "ledger";
                    let (tried, acked) = (x.tried, x.acked);
                    let (max, never): (Option<i64>, i64) = $aw!(c.query_one(
                        "SELECT max(seq), count(*) FILTER (WHERE seq < 0) FROM st_ledger WHERE w = $1", &(w,)))?;
                    same!(never, 0, "rolled back rows");
                    let max = max.unwrap_or(0);
                    if max < acked || max > tried {
                        wrong!("the ledger ends at {max}, acknowledged {acked}, tried {tried}");
                    }
                    $aw!(c.execute("DELETE FROM st_ledger WHERE w = $1 AND seq < $2", &(w, max - 20)))?;
                }
                10 => {
                    x.op = "batch";
                    let n = 1 + x.rng.below(40) as i64;
                    let fail = (x.rng.below(3) == 0).then(|| x.rng.below(n as u64) as i64);
                    let read = if x.rng.below(4) == 0 { x.rng.below(n as u64) as i64 } else { n };
                    let mut b = c.batch();
                    for i in 0..n {
                        if fail == Some(i) {
                            $aw!(b.add("SELECT 1 / ($1::int4 - $1)", &(1i32,)));
                        } else {
                            $aw!(b.add("SELECT $1::int8 + 1", &(seed as i64 >> 8 ^ i,)));
                        }
                    }
                    let mut r = $aw!(b.send())?;
                    for i in 0..read {
                        let got = $aw!(r.query_scalar::<i64>());
                        match (fail, got) {
                            (Some(f), Err(Error::Db(e))) if f == i && e.code == "22012" => break,
                            (Some(f), Ok(v)) if f == i => wrong!("statement {i} was to fail, gave {v}"),
                            (_, got) => same!(got?, (seed as i64 >> 8 ^ i) + 1, "batch {i} of {n}"),
                        }
                    }
                }
                11 => {
                    x.op = "pipeline";
                    let n = 1 + x.rng.below(60) as i64;
                    let every = 1 + x.rng.below(7) as i64;
                    let mut b = c.pipeline();
                    for i in 0..n {
                        if i % every == 1 {
                            $aw!(b.add("SELECT 1 / ($1::int4 - $1)", &(1i32,)));
                        } else {
                            $aw!(b.add("SELECT $1::int8, repeat('p', $2)", &(i, (i * 37 % 900) as i32)));
                        }
                    }
                    let mut r = $aw!(b.send())?;
                    for i in 0..n {
                        let got = $aw!(r.query_one::<(i64, String)>());
                        match got {
                            Err(Error::Db(e)) if i % every == 1 && e.code == "22012" => {}
                            got => {
                                let (v, s) = got?;
                                same!((v, s.len() as i64), (i, i * 37 % 900), "pipeline {i} of {n}");
                            }
                        }
                    }
                }
                12 => {
                    x.op = "refused";
                    let sql = ["SELECT 1 / 0", "SELEC 1", "SELECT * FROM st_nowhere", "INSERT INTO st_churn (id) VALUES (1)"]
                        [x.rng.below(4) as usize];
                    match $aw!(c.execute(sql, &())) {
                        Err(Error::Db(e)) if ["22012", "42601", "42P01", "23505"].contains(&e.code.as_str()) => {}
                        Ok(_) => wrong!("{sql} succeeded"),
                        Err(e) => return Err(e.into()),
                    }
                }
                13 | 14 => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i32;
                    let mut rows = $aw!(c.query("SELECT * FROM st_churn WHERE id = $1", &(id,)))?;
                    let Some(r) = $aw!(rows.next())? else { wrong!("no row {id}") };
                    same!(r.get::<i32, _>("id")?, id, "id");
                    same!(r.get::<&str, _>("note")?, format!("n{id}"), "note");
                    let ty = r.columns().iter().find(|c| c.name() == "v").map_or(0, |c| c.type_oid());
                    let v: i64 = match ty {
                        23 => r.get::<i32, _>("v")? as i64,
                        20 => r.get("v")?,
                        701 => r.get::<f64, _>("v")? as i64,
                        1700 => r.get::<dbio_postgres::types::Numeric, _>("v")?.to_string().parse().unwrap_or(-1),
                        _ => r.get::<&str, _>("v")?.parse().unwrap_or(-1),
                    };
                    same!(v, id as i64 * 3, "v of type {ty}");
                    if $aw!(rows.next())?.is_some() {
                        wrong!("two rows {id}");
                    }
                }
                15 => {
                    x.op = "copy";
                    let n = x.rng.below(2000) as i32;
                    let got = $aw!(c.copy_in_rows(&["st_copy"], &["w", "n", "body"], (0..n).map(|i| (w, i, "copied"))))?;
                    same!(got, n as u64, "copied in");
                    let mut out = Vec::new();
                    let got = $aw!(c.copy_out(&format!("COPY (SELECT g FROM generate_series(1, {n}) g) TO STDOUT"), &mut out))?;
                    same!(got, n as u64, "copied out");
                    same!(out.iter().filter(|b| **b == b'\n').count(), n as usize, "lines out");
                }
                16 => {
                    x.op = "copy left";
                    let mut cp = c.copy_in("COPY st_copy (w, n) FROM STDIN")?;
                    for i in 0..x.rng.below(2000) {
                        $aw!(cp.write_raw(format!("{w}\t{i}\n").as_bytes()))?;
                    }
                }
                _ => {
                    x.op = "many statements";
                    let k = x.rng.below(300) as i64;
                    let v: i64 = $aw!(c.query_scalar(&format!("SELECT $1::int8 * {k} /* {k} */"), &(3i64,)))?;
                    same!(v, 3 * k, "statement {k}");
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
