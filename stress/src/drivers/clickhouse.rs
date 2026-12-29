//! ClickHouse.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_clickhouse::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_clickhouse);
}

fn config(port: u16) -> Config {
    let mut c: Config = "clickhouse://dbio:dbio@127.0.0.1/dbio_test".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(CONNECT).io_timeout(Some(IO));
    // One run in two, the blocks travel compressed.
    c.compress(std::process::id().is_multiple_of(2));
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) => match d.code {
            // Shutting down, or the query stopped with the server; the
            // tables not loaded yet; the users not known yet.
            236 | 394 | 516 | 81 | 60 | 319 => Verdict::Down,
            // The table changed under the query; too many mutations.
            341 | 517 | 473 | 679 | 159 => Verdict::Fine,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for t in ["st_ledger", "st_churn"] {
        c.execute(&format!("DROP TABLE IF EXISTS {t} SYNC"), &())?;
    }
    c.execute(
        "CREATE TABLE st_ledger (w Int32, seq Int64, body String) ENGINE = MergeTree ORDER BY (w, seq)
         SETTINGS fsync_after_insert = 1, fsync_part_directory = 1",
        &(),
    )?;
    c.execute("CREATE TABLE st_churn (id Int32, v Int32, note String) ENGINE = MergeTree ORDER BY id", &())?;
    c.execute("INSERT INTO st_churn SELECT number, number * 3, concat('n', toString(number)) FROM numbers(100)", &())?;
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let ty = ["Int32", "Int64", "Int128", "Nullable(Int64)", "Nullable(Int32)"][x.rng.below(5) as usize];
    let sql = match x.rng.below(5) {
        0 | 1 => format!("ALTER TABLE st_churn MODIFY COLUMN v {ty}"),
        2 => "ALTER TABLE st_churn ADD COLUMN IF NOT EXISTS extra Array(String) DEFAULT ['x']".into(),
        3 => "ALTER TABLE st_churn DROP COLUMN IF EXISTS extra".into(),
        _ => "OPTIMIZE TABLE st_ledger".into(),
    };
    c.execute(&sql, &()).map(drop)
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
            let w = x.worker as i32;
            let seed = x.rng.next();
            match x.rng.below(16) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(200_000));
                    let v: String = $aw!(c.query_scalar("SELECT ?", &(s.as_str(),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                1..=4 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [10, 5000, 300_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let sql = "SELECT toInt64(number), concat('r', toString(number)) FROM numbers(?)";
                    let mut rows = $aw!(c.query(sql, &(n,)))?;
                    let mut i = 0;
                    while i < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        same!(r.get::<i64, _>(0)?, i, "number");
                        if i % 97 == 0 {
                            same!(r.get::<&str, _>(1)?, format!("r{i}"), "row");
                        }
                        i += 1;
                    }
                    if stop == i64::MAX {
                        same!(i, n, "rows");
                    }
                }
                5 | 6 => {
                    x.op = "insert";
                    let n = 1 + [0, 100, 30_000][x.rng.below(3) as usize];
                    let first = x.tried + 1;
                    // Seen only once acknowledged, or when cut short.
                    x.tried += n;
                    let leave = x.rng.below(5) == 0;
                    let mut ins = $aw!(c.insert("INSERT INTO st_ledger (w, seq, body) VALUES"))?;
                    for seq in first..first + n {
                        $aw!(ins.append(&(w, seq, "inserted")))?;
                    }
                    if !leave {
                        $aw!(ins.end())?;
                        x.acked = first + n - 1;
                    }
                }
                7 | 8 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    $aw!(c.execute("INSERT INTO st_ledger SELECT ?, ?, 'one'", &(w, seq)))?;
                    x.acked = seq;
                }
                9 | 10 => {
                    x.op = "ledger";
                    let max: i64 = $aw!(c.query_scalar("SELECT max(seq) FROM st_ledger WHERE w = ?", &(w,)))?;
                    if max < x.acked || max > x.tried {
                        wrong!("the ledger ends at {max}, acknowledged {}, tried {}", x.acked, x.tried);
                    }
                }
                11 => {
                    x.op = "refused";
                    let r = match x.rng.below(4) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        1 => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = ?", &(1,))),
                        // It fails after rows have come.
                        2 => $aw!(c.execute("SELECT throwIf(number = 200000) FROM numbers(300000)", &())),
                        _ => $aw!(c.execute("SELECT intDiv(1, ?)", &(0,))),
                    };
                    match r {
                        Err(Error::Db(e)) if [62, 60, 395, 153].contains(&e.code) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                _ => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i32;
                    let mut rows = $aw!(c.query("SELECT * FROM st_churn WHERE id = ?", &(id,)))?;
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
    ops!(; now; dbio_clickhouse);
}
mod k {
    ops!(async; later; dbio_clickhouse::kinetio);
}
