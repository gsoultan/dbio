//! SQL Server.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_mssql::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_mssql);
}

fn config(port: u16) -> Config {
    let mut c: Config =
        "sqlserver://sa:Dbio_test1!@127.0.0.1?database=dbio_stress&encrypt=disable".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(CONNECT).io_timeout(Some(IO)).statement_cache_capacity(super::cache());
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        // The statement was cancelled: a proxy gone silent, a busy server.
        Error::Timeout | Error::TxAborted => Verdict::Net,
        Error::Db(d) => match d.number {
            // Shutting down, recovering, or not yet open for logins.
            6005 | 6006 | 17142 | 17187 | 904 | 921 | 922 | 923 | 4060 | 18401 | 18451 | 18456 | 596 | 3980 => {
                Verdict::Down
            }
            // Deadlock, lock timeout, the schema changed under a query.
            1205 | 1222 | 3961 | 41302 => Verdict::Fine,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for sql in [
        "DROP TABLE IF EXISTS st_ledger, st_churn, st_bulk",
        "CREATE TABLE st_ledger (w int, seq bigint, body nvarchar(max), PRIMARY KEY (w, seq))",
        "CREATE TABLE st_bulk (w int, n int, s nvarchar(50))",
        "CREATE TABLE st_churn (id int PRIMARY KEY, v int, note nvarchar(20))",
        "INSERT INTO st_churn SELECT value, value * 3, CONCAT('n', value) FROM GENERATE_SERIES(0, 99)",
    ] {
        c.execute(sql, &())?;
    }
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let ty = ["int", "bigint", "nvarchar(20)", "decimal(18,0)", "varchar(max)", "nvarchar(max)", "varchar(30)"]
        [x.rng.below(7) as usize];
    let sql = match x.rng.below(9) {
        0..=2 => format!("ALTER TABLE st_churn ALTER COLUMN v {ty}"),
        3 | 4 => "IF COL_LENGTH('st_churn', 'extra') IS NULL ALTER TABLE st_churn ADD extra varbinary(max)
                  ELSE ALTER TABLE st_churn DROP COLUMN extra"
            .into(),
        5 => "UPDATE STATISTICS st_churn".into(),
        6 => "EXEC sp_recompile 'st_churn'".into(),
        7 => "DBCC FREEPROCCACHE WITH NO_INFOMSGS".into(),
        // Waits for every load under way, and makes the next ones wait.
        _ => "SET LOCK_TIMEOUT 300; TRUNCATE TABLE st_bulk; SET LOCK_TIMEOUT -1".into(),
    };
    c.execute(&sql, &()).map(drop)
}

const ONE: &str = "SELECT @p1";
const ECHO_MAX: usize = 2 << 20;
const BODY_MAX: usize = 100_000;
const ECHO: &str = "SELECT @p1, @p2";
const ROWS: &str = "SELECT value, CONCAT('r', value) FROM GENERATE_SERIES(CAST(1 AS bigint), CAST(@p1 AS bigint))";
const INSERT: &str = "INSERT INTO st_ledger VALUES (@p1, @p2, @p3)";
const COUNT: &str = "SELECT COUNT_BIG(*) FROM st_ledger WHERE w = @p1 AND seq >= @p2";
const LEDGER: &str =
    "SELECT MAX(seq), CAST(SUM(CASE WHEN seq < 0 THEN 1 ELSE 0 END) AS bigint) FROM st_ledger WHERE w = @p1";
const TRIM: &str = "DELETE FROM st_ledger WHERE w = @p1 AND seq < @p2";
fn many(k: i64) -> String {
    format!("SELECT @p1 * CAST({k} AS bigint) /* {k} */")
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        sql_ops!($($kw)?; $aw);

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let seed = x.rng.next();
            match x.rng.below(20) {
                0..=2 => {
                    let pipeline = x.rng.below(2) == 0;
                    x.op = if pipeline { "pipeline" } else { "batch" };
                    let n = 1 + x.rng.below(60) as i64;
                    let fail = if x.rng.below(3) == 0 { x.rng.below(n as u64) as i64 } else { -1 };
                    let read = if x.rng.below(4) == 0 { x.rng.below(n as u64) as i64 } else { n };
                    let mut b = if pipeline { c.pipeline() } else { c.batch() };
                    for i in 0..n {
                        if fail == i {
                            $aw!(b.add("SELECT 1 / (@p1 - @p1)", &(1i32,)));
                        } else {
                            $aw!(b.add("SELECT @p1, REPLICATE('p', @p2)", &(i ^ (seed as i64 >> 8), (i * 37 % 900) as i32)));
                        }
                    }
                    let mut r = $aw!(b.send())?;
                    for i in 0..read {
                        if fail == i {
                            match $aw!(r.query_scalar::<i32>()) {
                                Err(Error::Db(e)) if e.number == 8134 => {}
                                Err(e) => return Err(e.into()),
                                Ok(v) => wrong!("statement {i} was to fail, gave {v}"),
                            }
                            if !pipeline {
                                break;
                            }
                        } else {
                            let (v, s) = $aw!(r.query_one::<(i64, String)>())?;
                            same!((v, s.len() as i64), (i ^ (seed as i64 >> 8), i * 37 % 900), "{} {i} of {n}", x.op);
                        }
                    }
                }
                3 => {
                    x.op = "refused";
                    let r = match x.rng.below(4) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        1 => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = @p1", &(1,))),
                        2 => $aw!(c.execute("INSERT INTO st_churn (id) VALUES (1)", &())),
                        _ => $aw!(c.execute("INSERT INTO st_churn (id) VALUES (@p1)", &(2,))),
                    };
                    match r {
                        Err(Error::Db(e)) if [2812, 208, 2627].contains(&e.number) => {}
                        Ok(_) => wrong!("a bad statement succeeded"),
                        Err(e) => return Err(e.into()),
                    }
                }
                4..=6 => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i32;
                    let mut rows = match x.rng.below(3) {
                        0 => $aw!(c.query(&format!("SELECT * FROM st_churn WHERE id = {id}"), &()))?,
                        _ => $aw!(c.query("SELECT * FROM st_churn WHERE id = @p1", &(id,)))?,
                    };
                    let Some(r) = $aw!(rows.next())? else { wrong!("no row {id}") };
                    same!(r.get::<i32, _>("id")?, id, "id");
                    same!(r.get::<&str, _>("note")?, format!("n{id}"), "note");
                    let v = match r.get::<i64, _>("v") {
                        Ok(v) => v,
                        Err(_) => match r.get::<f64, _>("v") {
                            Ok(v) => v as i64,
                            Err(_) => r.get::<&str, _>("v")?.parse().unwrap_or(-1),
                        },
                    };
                    same!(v, id as i64 * 3, "v");
                    if $aw!(rows.next())?.is_some() {
                        wrong!("two rows {id}");
                    }
                }
                7 => {
                    x.op = "bulk";
                    let n = x.rng.below(3000) as i32;
                    let mut b = $aw!(c.bulk_insert("st_bulk", &["w", "n", "s"]))?;
                    for i in 0..n {
                        $aw!(b.send(&(x.worker as i32, i, "bulk row")))?;
                    }
                    if x.rng.below(4) != 0 {
                        same!($aw!(b.finish())?, n as u64, "bulk rows");
                    }
                }
                _ => $aw!(common(c, x))?,
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_mssql);
}
mod k {
    ops!(async; later; dbio_mssql::kinetio);
}
