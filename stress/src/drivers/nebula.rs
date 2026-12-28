//! NebulaGraph.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_nebula::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_nebula);
}

fn config(port: u16) -> Config {
    let mut c: Config = "nebula://root:nebula@127.0.0.1/dbio_test".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).io_timeout(Some(IO));
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        // The session of before the restart; storage not known yet.
        Error::Db(d)
            if [-1002, -1006].contains(&d.code) || d.message.contains("RPC") || d.message.contains("Storage Error") =>
        {
            Verdict::Down
        }
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.execute("CREATE TAG IF NOT EXISTS st_ledger(seq int, body string)", &())?;
    c.execute("CREATE TAG IF NOT EXISTS st_docs(n int, note string)", &())?;
    // Schema changes reach the storage with its next heartbeat; the setup is
    // tried again until they have.
    c.execute("INSERT VERTEX st_ledger(seq, body) VALUES 'probe':(0, '')", &())?;
    for i in 0..100 {
        c.execute(&format!("INSERT VERTEX st_docs(n, note) VALUES 'd{i}':({}, 'n{i}')", i * 3), &())?;
    }
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let i = x.rng.below(100);
    c.execute(&format!("INSERT VERTEX st_docs(n, note) VALUES 'd{i}':({}, 'n{i}')", i * 3), &()).map(drop)
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let v: i64 = $aw!(c.query_scalar("YIELD $n", &(("n", nonce),)))?;
            same!(v, nonce, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker;
            let seed = x.rng.next();
            match x.rng.below(14) {
                0 | 1 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(200_000));
                    let v: String = $aw!(c.query_scalar("YIELD $s", &(("s", s.as_str()),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                2..=5 => {
                    x.op = "rows";
                    let n = [10, 1000, 30_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let r = $aw!(c.execute("UNWIND range(1, $n) AS i RETURN i, 'r' + toString(i) AS s", &(("n", n),)))?;
                    let mut i = 0;
                    for row in r.rows() {
                        i += 1;
                        same!(row.get::<i64, _>("i")?, i, "i");
                        same!(row.get::<&str, _>("s")?, format!("r{i}"), "row");
                    }
                    same!(i, n, "rows");
                }
                6..=8 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = "b".repeat(x.rng.len(5000));
                    let sql = format!("INSERT VERTEX st_ledger(seq, body) VALUES 'w{w}-{seq}':({seq}, '{body}')");
                    $aw!(c.execute(&sql, &()))?;
                    x.acked = seq;
                }
                9 | 10 => {
                    x.op = "ledger";
                    if x.acked == 0 {
                        return Ok(());
                    }
                    let sql = format!("FETCH PROP ON st_ledger 'w{w}-{}', 'w{w}-{}' YIELD st_ledger.seq AS seq", x.acked, x.tried + 1);
                    let got: Vec<(i64,)> = $aw!(c.query_all(&sql, &()))?;
                    same!(got, vec![(x.acked,)], "the ledger's end");
                }
                11 => {
                    x.op = "refused";
                    let r = match x.rng.below(2) {
                        0 => $aw!(c.execute("YIELDD 1", &())).map(|_| ()),
                        _ => $aw!(c.execute("FETCH PROP ON nowhere 'a' YIELD nowhere.x", &())).map(|_| ()),
                    };
                    match r {
                        Err(Error::Db(e)) if [-1004, -1009, -1005].contains(&e.code) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                _ => {
                    x.op = "fetch";
                    let i = x.rng.below(100) as i64;
                    let sql = format!("FETCH PROP ON st_docs 'd{i}' YIELD st_docs.n AS n, st_docs.note AS note");
                    let got: (i64, String) = $aw!(c.query_one(&sql, &()))?;
                    same!(got, (i * 3, format!("n{i}")), "the vertex");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_nebula);
}
mod k {
    ops!(async; later; dbio_nebula::kinetio);
}
