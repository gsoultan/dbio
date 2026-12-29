//! Gremlin Server. Its TinkerGraph is in memory: a restart empties it, so
//! there is no ledger.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_gremlin::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_gremlin);
}

fn config(port: u16) -> Config {
    // One run in two speaks GraphBinary.
    let binary = if std::process::id().is_multiple_of(2) { "?serializer=graphbinary" } else { "" };
    let mut c: Config = format!("gremlin://127.0.0.1/gremlin{binary}").parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).io_timeout(Some(IO));
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed | Error::ClosedByServer(_) => Verdict::Net,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.ping()
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    match x.rng.below(2) {
        0 => c.execute("g.addV('churn').property('n', 1).iterate(); 1", &()).map(drop),
        _ => c.execute("g.V().hasLabel('churn').drop().iterate(); 1", &()).map(drop),
    }
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let v: i64 = $aw!(c.query_one("x", &(("x", nonce),)))?;
            same!(v, nonce, "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let seed = x.rng.next();
            match x.rng.below(12) {
                0 | 1 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(50_000));
                    let v: String = $aw!(c.query_one("x", &(("x", s.as_str()),)))?;
                    same!(v, s, "text of {}", s.len());
                }
                2..=6 => {
                    x.op = if x.rng.below(3) == 0 { "rows left" } else { "rows" };
                    let n = [10, 1000, 20_000][x.rng.below(3) as usize] + x.rng.below(100) as i64;
                    let stop = if x.op == "rows" { i64::MAX } else { x.rng.below(300) as i64 };
                    let mut rows = $aw!(c.submit("(1L..n).collect { 'r' + it }", &(("n", n),)))?;
                    let mut i = 0;
                    while i < stop {
                        let Some(s) = $aw!(rows.next_as::<&str>())? else { break };
                        i += 1;
                        same!(s, format!("r{i}"), "row");
                    }
                    if stop == i64::MAX {
                        same!(i, n, "rows");
                    }
                }
                7 | 8 => {
                    x.op = "session";
                    if !c.in_session() {
                        c.begin_session(false)?;
                    }
                    let n = seed as i32 as i64;
                    let v: i64 = $aw!(c.query_one("y = x; y", &(("x", n),)))?;
                    same!(v, n, "y");
                    let v: i64 = $aw!(c.query_one("y", &()))?;
                    same!(v, n, "y, kept by the session");
                    if x.rng.below(2) == 0 {
                        $aw!(c.end_session())?;
                    }
                }
                9 => {
                    x.op = "refused";
                    let r = match x.rng.below(2) {
                        0 => $aw!(c.execute("1 +", &())),
                        _ => $aw!(c.execute("nope.foo()", &())),
                    };
                    match r {
                        Err(Error::Server(e)) if [500, 597].contains(&e.code) => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad script succeeded"),
                    }
                }
                _ => {
                    x.op = "vertex";
                    let id: i64 = $aw!(c.query_one("g.addV('st').property('n', n).next().id()", &(("n", seed as i32 as i64),)))?;
                    let n: i64 = $aw!(c.query_one("g.V(vid).values('n')", &(("vid", id),)))?;
                    same!(n, seed as i32 as i64, "the vertex's property");
                    $aw!(c.execute("g.V(vid).drop().iterate(); 1", &(("vid", id),)))?;
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_gremlin);
}
mod k {
    ops!(async; later; dbio_gremlin::kinetio);
}
