//! Elasticsearch and OpenSearch. Its connection opens its socket again by
//! itself, so a dropped one is not the end of it.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, Verdict};
use crate::rng::text;
use dbio_elastic::{Bulk, Config, Conn, Error, Refresh};
use std::time::Duration;

pub struct It;

impl Driver for It {
    plumbing!(dbio_elastic);
}

const DOCS: u64 = 3000;

fn config(port: u16) -> Config {
    let url = format!("http://elastic:dbio-secret@127.0.0.1:{port}");
    let mut c: Config = url.parse().expect("a config");
    c.connect_timeout(Some(CONNECT)).read_timeout(IO).dead_timeout(Duration::ZERO);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) => match d.status {
            502..=504 | 401 => Verdict::Down,
            // Too busy; a scroll of before the restart.
            429 => Verdict::Fine,
            404 if d.error_type.contains("search_context") || d.body.contains("search_context") => Verdict::Down,
            _ => Verdict::Bad,
        },
        _ => Verdict::Bad,
    }
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for i in ["st_ledger", "st_docs"] {
        if c.index_exists(i)? {
            c.delete_index(i)?;
        }
    }
    let one = r#"{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"w":{"type":"integer"},"seq":{"type":"long"},"n":{"type":"long"}}}}"#;
    c.create_index("st_ledger", one)?;
    c.create_index("st_docs", one)?;
    let mut bulk = Bulk::new();
    for i in 0..DOCS {
        bulk.index("st_docs", &i.to_string(), &format!(r#"{{"n":{i},"note":"n{i}"}}"#));
    }
    c.bulk(&mut bulk, Refresh::Yes).map(drop)
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    match x.rng.below(3) {
        0 => c.request("POST", "/st_docs/_forcemerge?max_num_segments=1", "").map(drop),
        1 => c.request("PUT", "/st_docs/_mapping", r#"{"properties":{"extra":{"type":"keyword"}}}"#).map(drop),
        _ => {
            let id = x.rng.below(DOCS);
            c.index("st_docs", &id.to_string(), &format!(r#"{{"n":{id},"note":"n{id}"}}"#), Refresh::Yes).map(drop)
        }
    }
}

fn number(json: &str, key: &str) -> Option<i64> {
    let at = json.find(&format!("\"{key}\":"))? + key.len() + 3;
    let rest = json.get(at..)?.trim_start();
    rest.get(..rest.find(|c: char| c != '-' && !c.is_ascii_digit()).unwrap_or(rest.len()))?.parse().ok()
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let id = nonce as u64 % DOCS;
            let doc = $aw!(c.get("st_docs", &id.to_string()))?;
            same!(doc.and_then(|d| number(d, "n")), Some(id as i64), "the server's answer");
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as i64;
            let seed = x.rng.next();
            match x.rng.below(16) {
                0 => {
                    x.op = "echo";
                    let s = text(seed, x.rng.len(200_000)).replace(|c: char| c == '"' || c == '\\' || c < ' ', " ");
                    let r = $aw!(c.request("POST", "/_analyze?filter_path=tokens.end_offset",
                        r#"{"tokenizer":"keyword","text":"x"}"#))?;
                    same!(number(r, "end_offset"), Some(1), "analyze");
                    let id = format!("echo{w}");
                    let doc = format!(r#"{{"w":-1,"s":"{s}"}}"#);
                    $aw!(c.index("st_ledger", &id, &doc, Refresh::No))?;
                    let got = $aw!(c.get("st_ledger", &id))?;
                    same!(got, Some(doc.as_str()), "a document of {}", doc.len());
                }
                1 | 2 => {
                    x.op = if x.rng.below(3) == 0 { "scroll left" } else { "scroll" };
                    let size = [100, 1000][x.rng.below(2) as usize];
                    let stop = if x.op == "scroll" { usize::MAX } else { 1 };
                    let body = format!(r#"{{"size":{size},"sort":["_doc"]}}"#);
                    let mut s = $aw!(c.scroll("st_docs", &body, Duration::from_secs(20)))?;
                    let total = s.total();
                    let (mut n, mut pages) = (0, 0);
                    while pages < stop {
                        let Some(p) = $aw!(s.next())? else { break };
                        n += p.len() as u64;
                        pages += 1;
                    }
                    if stop == usize::MAX {
                        same!((n, total), (DOCS, DOCS), "documents of a scroll");
                    }
                }
                3..=6 => {
                    x.op = "search";
                    let id = x.rng.below(DOCS - 10);
                    let body = format!(
                        r#"{{"size":20,"sort":["n"],"query":{{"range":{{"n":{{"gte":{id},"lt":{}}}}}}}}}"#, id + 10);
                    let r = $aw!(c.search("st_docs", &body))?;
                    let got: Vec<_> = r.hits().map(|h| h.id.parse::<u64>().unwrap_or(u64::MAX)).collect();
                    same!(got, (id..id + 10).collect::<Vec<_>>(), "hits");
                }
                7 | 8 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let doc = format!(r#"{{"w":{w},"seq":{seq},"body":"{}"}}"#, "b".repeat(x.rng.len(5000)));
                    $aw!(c.create("st_ledger", &format!("{w}-{seq}"), &doc, Refresh::No))?;
                    x.acked = seq;
                }
                9 | 10 => {
                    x.op = "bulk";
                    let n = 1 + x.rng.below(300) as i64;
                    let mut bulk = Bulk::new();
                    for seq in x.tried + 1..=x.tried + n {
                        bulk.create("st_ledger", &format!("{w}-{seq}"), &format!(r#"{{"w":{w},"seq":{seq}}}"#));
                    }
                    x.tried += n;
                    let seq = x.tried;
                    let r = $aw!(c.bulk(&mut bulk, Refresh::No))?;
                    same!(r.len() as i64, n, "answers to a bulk");
                    if let Some(i) = r.items().find(|i| i.failed()) {
                        // Refused for want of room, or as it shuts down.
                        if i.status != 429 && i.status != 503 {
                            wrong!("a document of a bulk failed: {i:?}");
                        }
                        return Ok(());
                    }
                    x.acked = seq;
                }
                11 | 12 => {
                    x.op = "ledger";
                    if x.acked == 0 {
                        return Ok(());
                    }
                    let id = format!("{w}-{}", x.acked);
                    let Some(doc) = $aw!(c.get("st_ledger", &id))? else { wrong!("acknowledged {id} is gone") };
                    same!((number(doc, "w"), number(doc, "seq")), (Some(w), Some(x.acked)), "{id}");
                    if $aw!(c.get("st_ledger", &format!("{w}-{}", x.tried + 1)))?.is_some() {
                        wrong!("a document not written is there");
                    }
                }
                13 => {
                    x.op = "refused";
                    let r = match x.rng.below(2) {
                        0 => $aw!(c.search("st_docs", r#"{"query":{"nope":{}}}"#)).map(|_| ()),
                        _ => $aw!(c.search("st_nowhere", "{}")).map(|_| ()),
                    };
                    match r {
                        Err(Error::Db(e)) if e.status == 400 || e.error_type == "index_not_found_exception" => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad request succeeded"),
                    }
                }
                _ => {
                    x.op = "count";
                    same!($aw!(c.count("st_docs", ""))?, DOCS, "documents");
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_elastic);
}
mod k {
    ops!(async; later; dbio_elastic::kinetio);
}
