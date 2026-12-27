//! MySQL and MariaDB.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_mysql::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_mysql);
}

fn config(port: u16) -> Config {
    let mut c: Config =
        "mysql://dbio:dbio@127.0.0.1/dbio_test?allow-public-key-retrieval=true".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(CONNECT).io_timeout(Some(IO)).statement_cache_capacity(super::cache());
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) => match d.code {
            // Shutdown in progress, too many connections, killed by it.
            1053 | 1040 | 1927 | 1077 | 1079 | 4031 => Verdict::Down,
            // A login the proxy cut short, noticed by the server.
            1158..=1161 | 1184 | 1043 => Verdict::Net,
            // Deadlock, lock wait timeout, table definition changed.
            1213 | 1205 | 1412 => Verdict::Fine,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for sql in [
        "DROP TABLE IF EXISTS st_ledger, st_churn, st_old, st_load",
        "CREATE TABLE st_ledger (w INT, seq BIGINT, body LONGTEXT, PRIMARY KEY (w, seq)) ENGINE=InnoDB",
        "CREATE TABLE st_load (w INT, n INT) ENGINE=InnoDB",
        "CREATE TABLE st_churn (id INT PRIMARY KEY, v INT, note VARCHAR(20)) ENGINE=InnoDB",
        "INSERT INTO st_churn WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM s WHERE n < 99) SELECT n, n * 3, CONCAT('n', n) FROM s",
    ] {
        c.execute(sql, &())?;
    }
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let ty = ["INT", "BIGINT", "VARCHAR(20)", "DECIMAL(10,0)", "DOUBLE", "TEXT", "SMALLINT"][x.rng.below(7) as usize];
    match x.rng.below(9) {
        0..=2 => c.execute(&format!("ALTER TABLE st_churn MODIFY v {ty}"), &())?,
        3 | 4 => {
            let has: i64 = c.query_scalar("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'st_churn' AND column_name = 'extra'", &())?;
            let sql = if has > 0 {
                "ALTER TABLE st_churn DROP COLUMN extra"
            } else {
                "ALTER TABLE st_churn ADD COLUMN extra VARCHAR(3000) DEFAULT 'zz' FIRST"
            };
            c.execute(sql, &())?
        }
        5 => c.execute("ANALYZE TABLE st_churn", &())?,
        6 => {
            c.execute("DROP TABLE IF EXISTS st_old, st_new", &())?;
            c.execute("CREATE TABLE st_new (note VARCHAR(30), v BIGINT, id INT PRIMARY KEY) ENGINE=InnoDB", &())?;
            c.execute("INSERT INTO st_new (id, v, note) SELECT id, v, note FROM st_churn", &())?;
            c.execute("RENAME TABLE st_churn TO st_old, st_new TO st_churn", &())?
        }
        7 => c.execute("FLUSH TABLES st_churn", &()).or(Ok::<_, Error>(0))?,
        _ => {
            // Not DELETE, whose locks keep LOAD DATA waiting; nor for long
            // behind a load whose client went silent, with others behind it.
            c.execute("SET lock_wait_timeout = 1", &())?;
            c.execute("TRUNCATE st_load", &())?
        }
    };
    Ok(())
}

const SEQ: &str = "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1000) \
     SELECT a.n + 1000 * (b.n - 1) AS g, CONCAT('r', a.n + 1000 * (b.n - 1)), REPEAT('y', a.n % 50) FROM s a, s b WHERE b.n <= ? AND a.n <= ?";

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
            match x.rng.below(18) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(3 << 20));
                    let n = seed as i64;
                    let (a, b): (i64, String) = $aw!(c.query_one("SELECT ?, ?", &(n, s.as_str())))?;
                    same!(a, n, "number");
                    same!(b, s, "text of {}", s.len());
                }
                1 => {
                    x.op = "packets";
                    // Around the 16 MiB at which a packet is split.
                    if x.rng.below(20) == 0 {
                        let n = (1usize << 24) - 40 + x.rng.below(80) as usize;
                        let v = vec![(seed % 251) as u8; n];
                        let (l, b): (i64, Vec<u8>) = $aw!(c.query_one("SELECT LENGTH(?), ?", &(&v[..], &v[..])))?;
                        same!(l, n as i64, "length");
                        if b != v {
                            wrong!("{n} bytes came back as {}", b.len());
                        }
                    }
                }
                2 | 3 => {
                    x.op = "rows";
                    let (k, n) = (1 + x.rng.below(3) as i32, 1 + x.rng.below(1000) as i32);
                    let mut rows = $aw!(c.query(SEQ, &(k, n)))?;
                    let mut i = 0;
                    while let Some(r) = $aw!(rows.next())? {
                        i += 1;
                        let g = r.get::<i64, _>(0)?;
                        same!(r.get::<&str, _>(1)?, format!("r{g}"), "row text");
                        same!(r.get::<&str, _>(2)?.len(), g as usize % 1000 % 50, "row pad");
                    }
                    same!(i, k * n, "rows");
                }
                4 => {
                    x.op = "rows left";
                    let k = [1, 1, 40][x.rng.below(3) as usize];
                    let mut rows = $aw!(c.query(SEQ, &(k, 700)))?;
                    for _ in 0..x.rng.below(20) {
                        let Some(r) = $aw!(rows.next())? else { break };
                        same!(r.get::<&str, _>(1)?, format!("r{}", r.get::<i64, _>(0)?), "row");
                    }
                }
                5 | 6 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = text(seq as u64, x.rng.len(100_000));
                    let n = $aw!(c.execute("INSERT INTO st_ledger VALUES (?, ?, ?)", &(w, seq, body.as_str())))?;
                    x.acked = seq;
                    same!(n, 1, "inserted");
                }
                7 => {
                    x.op = "transaction";
                    let mut tx = $aw!(c.transaction())?;
                    let n = 1 + x.rng.below(5) as i64;
                    let first = x.tried + 1;
                    x.tried += n;
                    for seq in first..first + n {
                        $aw!(tx.execute("INSERT INTO st_ledger VALUES (?, ?, 'tx')", &(w, seq)))?;
                    }
                    if x.rng.below(3) == 0 {
                        let mut sp = $aw!(tx.savepoint())?;
                        $aw!(sp.execute("INSERT INTO st_ledger VALUES (?, ?, 'never')", &(w, -1i64)))?;
                        if x.rng.below(2) == 0 {
                            $aw!(sp.rollback())?;
                        }
                    }
                    let got: i64 = $aw!(tx.query_scalar("SELECT COUNT(*) FROM st_ledger WHERE w = ? AND seq >= ?", &(w, first)))?;
                    same!(got, n, "rows in the transaction");
                    $aw!(tx.commit())?;
                    x.acked = first + n - 1;
                }
                8 => {
                    x.op = "rollback";
                    let mut tx = $aw!(c.transaction())?;
                    $aw!(tx.execute("INSERT INTO st_ledger VALUES (?, ?, 'never')", &(w, -2i64)))?;
                    if x.rng.below(2) == 0 {
                        $aw!(tx.rollback())?;
                    }
                }
                9 | 10 => {
                    x.op = "ledger";
                    let (tried, acked) = (x.tried, x.acked);
                    let (max, never): (Option<i64>, i64) = $aw!(c.query_one(
                        "SELECT MAX(seq), COUNT(IF(seq < 0, 1, NULL)) FROM st_ledger WHERE w = ?", &(w,)))?;
                    same!(never, 0, "rolled back rows");
                    let max = max.unwrap_or(0);
                    if max < acked || max > tried {
                        wrong!("the ledger ends at {max}, acknowledged {acked}, tried {tried}");
                    }
                    $aw!(c.execute("DELETE FROM st_ledger WHERE w = ? AND seq < ?", &(w, max - 20)))?;
                }
                11 | 12 => {
                    let pipeline = x.rng.below(2) == 0;
                    x.op = if pipeline { "pipeline" } else { "batch" };
                    let n = 1 + x.rng.below(60) as i64;
                    let fail = if x.rng.below(3) == 0 { x.rng.below(n as u64) as i64 } else { -1 };
                    let read = if x.rng.below(4) == 0 { x.rng.below(n as u64) as i64 } else { n };
                    let mut b = if pipeline { c.pipeline() } else { c.batch() };
                    for i in 0..n {
                        if fail == i {
                            $aw!(b.add("INSERT INTO st_churn (id) VALUES (?)", &(1i32,)));
                        } else {
                            $aw!(b.add("SELECT ?, REPEAT('p', ?)", &(i ^ (seed as i64 >> 8), (i * 37 % 900) as i32)));
                        }
                    }
                    let mut r = $aw!(b.send())?;
                    for i in 0..read {
                        if fail == i {
                            match $aw!(r.execute()) {
                                Err(Error::Db(e)) if e.code == 1062 => {}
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
                13 => {
                    x.op = "refused";
                    let r = match x.rng.below(4) {
                        0 => $aw!(c.execute("SELEC 1", &())),
                        1 => $aw!(c.execute("SELECT * FROM st_nowhere WHERE id = ?", &(1,))),
                        2 => $aw!(c.execute("INSERT INTO st_churn (id) VALUES (1)", &())),
                        _ => $aw!(c.execute("INSERT INTO st_churn (id) VALUES (?)", &(2,))),
                    };
                    match r {
                        Err(Error::Db(e)) if [1064, 1146, 1062].contains(&e.code) => {}
                        Ok(_) => wrong!("a bad statement succeeded"),
                        Err(e) => return Err(e.into()),
                    }
                }
                14 | 15 => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i32;
                    let mut rows = match x.rng.below(3) {
                        0 => $aw!(c.query(&format!("SELECT * FROM st_churn WHERE id = {id}"), &()))?,
                        _ => $aw!(c.query("SELECT * FROM st_churn WHERE id = ?", &(id,)))?,
                    };
                    let Some(r) = $aw!(rows.next())? else { wrong!("no row {id}") };
                    same!(r.get::<i32, _>("id")?, id, "id");
                    same!(r.get::<&str, _>("note")?, format!("n{id}"), "note");
                    let v = match r.get::<f64, _>("v") {
                        Ok(v) => v as i64,
                        Err(_) => r.get::<&str, _>("v")?.parse().unwrap_or(-1),
                    };
                    same!(v, id as i64 * 3, "v");
                    if $aw!(rows.next())?.is_some() {
                        wrong!("two rows {id}");
                    }
                }
                16 => {
                    x.op = "load data";
                    let n = x.rng.below(20_000);
                    let mut data = Vec::new();
                    for i in 0..n {
                        data.extend_from_slice(format!("{w}\t{i}\n").as_bytes());
                    }
                    let got = $aw!(c.load_data_local("LOAD DATA LOCAL INFILE 'x' INTO TABLE st_load", &mut &data[..]))?;
                    same!(got, n, "loaded");
                }
                _ => {
                    x.op = "many statements";
                    let k = x.rng.below(300) as i64;
                    let v: i64 = $aw!(c.query_scalar(&format!("SELECT CAST(? AS SIGNED) * {k} /* {k} */"), &(3i64,)))?;
                    same!(v, 3 * k, "statement {k}");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_mysql);
}
mod k {
    ops!(async; later; dbio_mysql::kinetio);
}
