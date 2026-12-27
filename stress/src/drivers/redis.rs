//! Redis, with its append-only file synced on every write, so that what
//! it acknowledges survives a kill.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_redis::{Config, Conn, Error};

pub struct It;

impl Driver for It {
    plumbing!(dbio_redis);
}

fn config(port: u16) -> Config {
    let mut c = Config::new();
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).io_timeout(Some(IO));
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        _ if e.kind().is_some_and(|k| ["LOADING", "MASTERDOWN"].contains(&k)) => Verdict::Down,
        // The key watched changed.
        Error::TxAborted(None) => Verdict::Fine,
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    c.cmd::<(), _>(&("FLUSHALL",))?;
    for i in 0..100 {
        c.set(format!("st:churn:{i}"), i * 3)?;
    }
    Ok(())
}

/// Changes to what is cached on the client, and to the server under it.
fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let i = x.rng.below(100);
    match x.rng.below(6) {
        0..=3 => c.set(format!("st:churn:{i}"), i * 3),
        4 => c.cmd::<(), _>(&("SCRIPT", "FLUSH")),
        _ => c.del(&format!("st:fill:{}", x.rng.below(10))).map(drop),
    }
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;
        use std::time::Duration;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let v: String = $aw!(c.cmd(&("ECHO", nonce)))?;
            same!(v, nonce.to_string(), "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker;
            let seed = x.rng.next();
            match x.rng.below(16) {
                0 | 1 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(3 << 20));
                    let v: &str = $aw!(c.cmd(&("ECHO", s.as_str())))?;
                    same!(v, s, "text of {}", s.len());
                }
                2 => {
                    x.op = "large value";
                    let k = format!("st:large:{w}");
                    let s = text(seed, x.rng.len(1 << 20));
                    $aw!(c.set(&k, s.as_str()))?;
                    let v: Option<&str> = $aw!(c.get(&k))?;
                    same!(v, Some(s.as_str()), "value of {}", s.len());
                }
                3..=5 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    $aw!(c.set(format!("st:ledger:{w}"), seq))?;
                    x.acked = seq;
                }
                6..=8 => {
                    x.op = "ledger";
                    let v: i64 = $aw!(c.get(format!("st:ledger:{w}")))?.unwrap_or(0);
                    if v < x.acked || v > x.tried {
                        wrong!("the ledger is at {v}, acknowledged {}, tried {}", x.acked, x.tried);
                    }
                }
                9 | 10 => {
                    x.op = "pipeline";
                    let n = 1 + x.rng.below(500) as i64;
                    let read = if x.rng.below(3) == 0 { x.rng.below(n as u64) as i64 } else { n };
                    let mut p = $aw!(c.pipeline())?;
                    for i in 0..n {
                        match i % 7 {
                            3 => p.cmd(&("LPUSH", "st:churn:1", 1)),
                            4 => p.cmd(&("ECHO", text(i as u64, (i * 131 % 5000) as usize))),
                            _ => p.cmd(&("ECHO", seed as i64 ^ i)),
                        };
                    }
                    let mut r = $aw!(p.send())?;
                    for i in 0..read {
                        match i % 7 {
                            3 => match $aw!(r.next::<i64>()) {
                                Err(e) if e.kind() == Some("WRONGTYPE") => {}
                                Err(e) => return Err(e.into()),
                                Ok(v) => wrong!("command {i} was to fail, gave {v}"),
                            },
                            4 => same!($aw!(r.next::<&str>())?, text(i as u64, (i * 131 % 5000) as usize), "{i} of {n}"),
                            _ => same!($aw!(r.next::<i64>())?, seed as i64 ^ i, "{i} of {n}"),
                        }
                    }
                }
                11 => {
                    x.op = "transaction";
                    x.tried += 1;
                    let seq = x.tried;
                    let mut t = $aw!(c.transaction())?;
                    t.cmd(&("SET", format!("st:ledger:{w}"), seq)).cmd(&("ECHO", seq));
                    let mut r = $aw!(t.send())?;
                    x.acked = seq;
                    if x.rng.below(3) > 0 {
                        $aw!(r.next::<()>())?;
                        same!($aw!(r.next::<i64>())?, seq, "in a transaction");
                    }
                }
                12 => {
                    x.op = "refused";
                    let r = match x.rng.below(3) {
                        0 => $aw!(c.cmd::<(), _>(&("NOSUCH",))),
                        1 => $aw!(c.cmd::<(), _>(&("LPUSH", "st:churn:1", "x"))),
                        _ => $aw!(c.cmd::<(), _>(&("EVALSHA", "0123456789012345678901234567890123456789", 0))),
                    };
                    match r {
                        Err(e) if [Some("ERR"), Some("WRONGTYPE"), Some("NOSCRIPT")].contains(&e.kind()) => {}
                        Err(e) => return Err(e.into()),
                        Ok(()) => wrong!("a bad command succeeded"),
                    }
                }
                13 => {
                    x.op = "client cache";
                    $aw!(c.enable_cache(16))?;
                    for _ in 0..30 {
                        let i = x.rng.below(100) as i64;
                        let v: Option<i64> = $aw!(c.cached(&("GET", format!("st:churn:{i}"))))?;
                        same!(v, Some(i * 3), "cached {i}");
                    }
                    if x.rng.below(2) == 0 {
                        $aw!(c.disable_cache())?;
                    }
                }
                14 => {
                    x.op = "subscriber";
                    let ch = format!("st:ch:{w}");
                    let mut s = $aw!(c.subscriber())?;
                    $aw!(s.subscribe(&ch))?;
                    let _ = $aw!(s.recv_timeout(Duration::from_millis(5)))?;
                    $aw!(s.unsubscribe(&ch))?;
                }
                _ => {
                    x.op = "many keys";
                    let keys: Vec<String> = (0..x.rng.below(200)).map(|i| format!("st:churn:{}", i % 130)).collect();
                    let v: Vec<Option<i64>> = $aw!(c.cmd(&("MGET", "none", &keys[..])))?;
                    same!(v.len(), keys.len() + 1, "values");
                    for (i, v) in v.iter().skip(1).enumerate() {
                        let i = i as i64 % 130;
                        same!(*v, (i < 100).then_some(i * 3), "value {i}");
                    }
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_redis);
}
mod k {
    ops!(async; later; dbio_redis::kinetio);
}
