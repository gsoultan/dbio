//! Cassandra and ScyllaDB: one connection at a time from a pool.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_cassandra::{BatchKind, Config, Conn, Error, code};

pub struct It;

impl Driver for It {
    plumbing!(dbio_cassandra);
}

fn config(port: u16) -> Config {
    let mut c: Config = "cassandra://dbio:dbio@127.0.0.1/dbio_test".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).io_timeout(Some(IO));
    c.statement_cache_size(super::cache());
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        // ScyllaDB's word for a PREPARE that met a change of its table.
        Error::Db(d) if d.message == "std::exception" => Verdict::Fine,
        // Starting: the roles or the replicas are not there yet.
        Error::Db(d)
            if [
                code::SERVER,
                code::UNAVAILABLE,
                code::OVERLOADED,
                code::BOOTSTRAPPING,
                code::CREDENTIALS,
                code::UNAUTHORIZED,
            ]
            .contains(&d.code) =>
        {
            Verdict::Down
        }
        Error::Db(d) if [code::WRITE_TIMEOUT, code::READ_TIMEOUT].contains(&d.code) => Verdict::Fine,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for t in ["st_ledger", "st_churn", "st_rows", "st_echo"] {
        c.execute(&format!("DROP TABLE IF EXISTS {t}"), &())?;
    }
    c.execute("CREATE TABLE st_ledger (w int, seq bigint, body text, PRIMARY KEY (w, seq)) WITH CLUSTERING ORDER BY (seq DESC)", &())?;
    c.execute("CREATE TABLE st_churn (id int PRIMARY KEY, v bigint, note text)", &())?;
    c.execute("CREATE TABLE st_echo (w int PRIMARY KEY, s text)", &())?;
    c.execute("CREATE TABLE st_rows (p int, i int, s text, PRIMARY KEY (p, i))", &())?;
    for i in 0..100 {
        c.execute("INSERT INTO st_churn (id, v, note) VALUES (?, ?, ?)", &(i, i as i64 * 3, format!("n{i}")))?;
    }
    for i in 0..6000 {
        c.execute("INSERT INTO st_rows (p, i, s) VALUES (0, ?, ?)", &(i, format!("r{i}")))?;
    }
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let col = ["a", "extra", "zz"][x.rng.below(3) as usize];
    let ty = ["int", "text", "list<int>", "blob"][x.rng.below(4) as usize];
    let sql = match x.rng.below(3) {
        // A dropped column may come back only as what it was.
        0 => format!("ALTER TABLE st_churn ADD {col}_{} {ty}", ty.len()),
        1 => format!("ALTER TABLE st_churn DROP {col}_{}", ty.len()),
        _ => format!("ALTER TABLE st_churn WITH comment = '{}'", x.rng.next()),
    };
    match c.execute(&sql, &()) {
        // The column is there, or is not.
        Err(Error::Db(e)) if e.code == code::INVALID => Ok(()),
        r => r.map(drop),
    }
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let id = nonce.rem_euclid(100) as i32;
            let v: i64 = $aw!(c.query_scalar("SELECT v FROM st_churn WHERE id = ?", &(id,)))?;
            same!(v, id as i64 * 3, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i32;
            let seed = x.rng.next();
            match x.rng.below(16) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(1 << 20));
                    $aw!(c.execute("INSERT INTO st_echo (w, s) VALUES (?, ?)", &(w, s.as_str())))?;
                    let v: String = $aw!(c.query_scalar("SELECT s FROM st_echo WHERE w = ?", &(w,)))?;
                    same!(v, s, "text of {}", s.len());
                }
                1..=4 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = x.rng.below(6000) as i32;
                    let stop = if x.op == "rows" { i32::MAX } else { x.rng.below(300) as i32 };
                    let mut rows = $aw!(c.query("SELECT i, s FROM st_rows WHERE p = 0 AND i < ?", &(n,)))?;
                    let mut i = 0;
                    while i < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        same!(r.get::<i32, _>(0)?, i, "i");
                        same!(r.get::<&str, _>(1)?, format!("r{i}"), "row");
                        i += 1;
                    }
                    if stop == i32::MAX {
                        same!(i, n, "rows");
                    }
                }
                5..=7 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = text(seq as u64, x.rng.len(20_000));
                    $aw!(c.execute("INSERT INTO st_ledger (w, seq, body) VALUES (?, ?, ?)", &(w, seq, body)))?;
                    x.acked = seq;
                }
                8 => {
                    x.op = "batch";
                    let n = 1 + x.rng.below(40) as i64;
                    let first = x.tried + 1;
                    x.tried += n;
                    let mut b = c.batch(if x.rng.below(2) == 0 { BatchKind::Logged } else { BatchKind::Unlogged });
                    for seq in first..first + n {
                        $aw!(b.add("INSERT INTO st_ledger (w, seq, body) VALUES (?, ?, 'b')", &(w, seq)));
                    }
                    $aw!(b.send())?;
                    x.acked = first + n - 1;
                }
                9 | 10 => {
                    x.op = "ledger";
                    let max: Option<(i64,)> = $aw!(c.query_opt("SELECT seq FROM st_ledger WHERE w = ? LIMIT 1", &(w,)))?;
                    let max = max.map_or(0, |m| m.0);
                    if max < x.acked || max > x.tried {
                        wrong!("the ledger ends at {max}, acknowledged {}, tried {}", x.acked, x.tried);
                    }
                    $aw!(c.execute("DELETE FROM st_ledger WHERE w = ? AND seq < ?", &(w, max - 20)))?;
                }
                11 => {
                    x.op = "refused";
                    let r = match x.rng.below(3) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        1 => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = ?", &(1,))),
                        _ => $aw!(c.execute("INSERT INTO st_churn (nope) VALUES (?)", &(1,))),
                    };
                    match r {
                        Err(Error::Db(e)) if [code::SYNTAX, code::INVALID].contains(&e.code) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                12 => {
                    x.op = "many statements";
                    let k = x.rng.below(300) as i64;
                    let v: i64 = $aw!(c.query_scalar(&format!("SELECT v FROM st_churn WHERE id = ? LIMIT {}", k + 1), &(5,)))?;
                    same!(v, 15, "statement {k}");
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
    ops!(; now; dbio_cassandra);
}
mod k {
    ops!(async; later; dbio_cassandra::kinetio);
}
