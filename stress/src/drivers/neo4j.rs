//! Neo4j.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_neo4j::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_neo4j);
}

fn config(port: u16) -> Config {
    let mut c: Config = "bolt://neo4j:dbio-test-pass@127.0.0.1".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).io_timeout(Some(IO));
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) if d.code.starts_with("Neo.TransientError.General") => Verdict::Down,
        Error::Db(d) if d.code.starts_with("Neo.TransientError.") => Verdict::Fine,
        Error::Db(d) if ["DatabaseUnavailable", "Shutdown", "AuthProvider"].iter().any(|s| d.code.contains(s)) => {
            Verdict::Down
        }
        // A plan with the index that the churn is just making.
        Error::Db(d) if d.message.contains("Index is still populating") => Verdict::Fine,
        // The kernel is stopping under the transaction.
        Error::Db(d) if d.code == "Neo.DatabaseError.Transaction.TransactionStartFailed" => Verdict::Down,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for l in ["Ledger", "Churn"] {
        c.execute(&format!("MATCH (n:{l}) CALL (n) {{ DETACH DELETE n }} IN TRANSACTIONS OF 5000 ROWS"), &())?;
    }
    c.execute("CREATE INDEX ledger IF NOT EXISTS FOR (n:Ledger) ON (n.w, n.seq)", &())?;
    c.execute("UNWIND range(0, 99) AS i CREATE (:Churn {id: i, v: i * 3, note: 'n' + i})", &())?;
    Ok(())
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let sql = match x.rng.below(4) {
        0 => "CREATE INDEX churn IF NOT EXISTS FOR (n:Churn) ON (n.id)",
        1 => "DROP INDEX churn IF EXISTS",
        2 => "CALL db.clearQueryCaches()",
        _ => "MATCH (n:Churn) SET n.extra = timestamp()",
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
            let v: i64 = $aw!(c.query_scalar("RETURN $v", &(("v", nonce),)))?;
            same!(v, nonce, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i64;
            let seed = x.rng.next();
            match x.rng.below(16) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(1 << 20));
                    let v: String = $aw!(c.query_scalar("RETURN $s", &(("s", s.as_str()),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                1..=4 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [10, 1500, 30_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let sql = "UNWIND range(0, $n - 1) AS i RETURN i, 'r' + i AS s";
                    let mut rows = $aw!(c.query(sql, &(("n", n),)))?;
                    let mut i = 0;
                    while i < stop {
                        let Some(r) = $aw!(rows.next())? else { break };
                        same!(r.get::<i64, _>(0)?, i, "i");
                        same!(r.get::<&str, _>(1)?, format!("r{i}"), "row");
                        i += 1;
                    }
                    if stop == i64::MAX {
                        same!(i, n, "rows");
                    }
                }
                5 | 6 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let body = text(seq as u64, x.rng.len(5000));
                    $aw!(c.execute("CREATE (:Ledger {w: $w, seq: $seq, body: $b})", &(("w", w), ("seq", seq), ("b", body))))?;
                    x.acked = seq;
                }
                7..=9 => {
                    x.op = "transaction";
                    let keep = x.rng.below(2) == 0;
                    let seq = if keep { x.tried + 1 } else { -1 };
                    if keep {
                        x.tried = seq;
                    }
                    let mut tx = $aw!(c.begin())?;
                    $aw!(tx.execute("CREATE (:Ledger {w: $w, seq: $seq})", &(("w", w), ("seq", seq))))?;
                    let n: i64 = $aw!(tx.query_scalar("MATCH (n:Ledger {w: $w, seq: $seq}) RETURN count(n)", &(("w", w), ("seq", seq))))?;
                    same!(n, 1, "nodes in the transaction");
                    if x.rng.below(5) == 0 {
                        // A statement refused ends the transaction.
                        match $aw!(tx.query_scalar::<i64, _>("RETURN 1 / 0", &())) {
                            Err(Error::Db(_)) => {}
                            Err(e) => return Err(e.into()),
                            Ok(_) => wrong!("divided by zero"),
                        }
                    } else if keep {
                        $aw!(tx.commit())?;
                        x.acked = seq;
                    } else if x.rng.below(2) == 0 {
                        $aw!(tx.rollback())?;
                    }
                }
                10 | 11 => {
                    x.op = "ledger";
                    let (max, never): (Option<i64>, i64) = $aw!(c.query_one(
                        "MATCH (n:Ledger {w: $w}) RETURN max(n.seq), sum(CASE WHEN n.seq < 0 THEN 1 ELSE 0 END)", &(("w", w),)))?;
                    let max = max.unwrap_or(0);
                    same!(never, 0, "rolled back nodes");
                    if max < x.acked || max > x.tried {
                        wrong!("the ledger ends at {max}, acknowledged {}, tried {}", x.acked, x.tried);
                    }
                    $aw!(c.execute("MATCH (n:Ledger {w: $w}) WHERE n.seq < $m DELETE n", &(("w", w), ("m", max - 20))))?;
                }
                12 => {
                    x.op = "refused";
                    let r = match x.rng.below(3) {
                        0 => $aw!(c.execute("RETUR 1", &())),
                        1 => $aw!(c.query_all::<(i64,), _>("UNWIND range(-500, 5) AS i RETURN 1 / i", &())).map(|_| Default::default()),
                        _ => $aw!(c.execute("RETURN $missing", &())),
                    };
                    match r {
                        Err(Error::Db(e)) if e.code.starts_with("Neo.ClientError.Statement") => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad statement succeeded"),
                    }
                }
                _ => {
                    x.op = "churned";
                    let id = x.rng.below(100) as i64;
                    let sql = "MATCH (n:Churn {id: $id}) RETURN n.id, n.v, n.note";
                    let got: Option<(i64, i64, String)> = $aw!(c.query_opt(sql, &(("id", id),)))?;
                    same!(got, Some((id, id * 3, format!("n{id}"))), "node");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_neo4j);
}
mod k {
    ops!(async; later; dbio_neo4j::kinetio);
}
