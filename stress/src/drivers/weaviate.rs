//! Weaviate, over REST and GraphQL.

use crate::lab::{CONNECT, Ctx, Done, Driver, IO, RESTARTED, Verdict};
use dbio_weaviate::{Batch, Config, Conn, Error, GetRequest, NearVector, Object};

pub struct It;

impl Driver for It {
    plumbing!(dbio_weaviate);
}

const OBJECTS: u64 = 300;

fn config(port: u16) -> Config {
    let mut c: Config = "weaviate://dbio-key@127.0.0.1".parse().expect("a config");
    c.host("127.0.0.1", port).connect_timeout(Some(CONNECT)).read_timeout(IO);
    c
}

fn verdict(e: &Error) -> Verdict {
    match e {
        Error::Io(_) | Error::Closed => Verdict::Net,
        Error::Db(d) if (502..=504).contains(&d.status) => Verdict::Down,
        // A write as it shuts down or before its one node leads.
        Error::Db(d)
            if d.message.contains("non-existing index")
                || d.message.contains("leader")
                || d.message.contains("shutdown")
                || d.message.contains("shut down") =>
        {
            Verdict::Down
        }
        _ => Verdict::Bad,
    }
}

/// Killed, Weaviate 1.33 keeps the objects, but can lose their vectors'
/// index; and for a moment after it starts it answers without the objects
/// it has still to load. What it does answer with must be right even so.
fn killed() -> bool {
    RESTARTED.load(std::sync::atomic::Ordering::Relaxed)
}

fn id(w: u64, n: u64) -> String {
    format!("00000000-0000-0000-{w:04}-{n:012}")
}

fn setup(c: &mut Conn) -> Result<(), Error> {
    for class in ["StLedger", "StDocs"] {
        if c.class_exists(class)? {
            c.delete_class(class)?;
        }
        c.create_class(&format!(
            r#"{{"class":"{class}","vectorizer":"none","vectorIndexConfig":{{"distance":"l2-squared"}},"properties":[{{"name":"n","dataType":["int"]}},{{"name":"note","dataType":["text"]}}]}}"#
        ))?;
    }
    let mut batch = Batch::new();
    for i in 0..OBJECTS {
        batch.add(&Object {
            class: "StDocs",
            id: &id(0, i),
            properties: &format!(r#"{{"n":{i},"note":"n{i}"}}"#),
            vector: &[i as f32, 1.0],
            ..Default::default()
        })?;
    }
    c.batch_create(&mut batch).map(drop)
}

fn churn(c: &mut Conn, x: &mut Ctx) -> Result<(), Error> {
    let i = x.rng.below(OBJECTS);
    c.replace(&Object {
        class: "StDocs",
        id: &id(0, i),
        properties: &format!(r#"{{"n":{i},"note":"n{i}"}}"#),
        vector: &[i as f32, 1.0],
        ..Default::default()
    })
}

macro_rules! ops {
    ($($kw:ident)?; $aw:ident; $m:path) => {
        use super::*;
        use $m as api;
        use crate::{same, wrong};
        use api::Conn;

        pub $($kw)? fn check(c: &mut Conn, nonce: i64) -> Done<Error> {
            let i = nonce as u64 % OBJECTS;
            let Some(o) = $aw!(c.get("StDocs", &id(0, i), "", false))? else {
                if killed() {
                    return Ok(());
                }
                wrong!("no object {i}")
            };
            if !o.properties.contains(&format!("\"n{i}\"")) {
                wrong!("object {i} is {}", o.properties);
            }
            Ok(())
        }

        pub $($kw)? fn op(c: &mut Conn, x: &mut Ctx) -> Done<Error> {
            let w = x.worker as u64 + 1;
            match x.rng.below(14) {
                0..=4 => {
                    x.op = "search";
                    let at = 5 + x.rng.below(OBJECTS - 10) as i64;
                    let v = [at as f32, 1.0];
                    let r = GetRequest {
                        class: "StDocs",
                        properties: &["n", "note"],
                        additional: &["id"],
                        near_vector: Some(NearVector { vector: &v, ..Default::default() }),
                        limit: 1,
                        ..Default::default()
                    };
                    let mut hits = $aw!(c.search(&r))?;
                    let Some(h) = hits.next()? else {
                        if killed() {
                            return Ok(());
                        }
                        wrong!("no hit")
                    };
                    let n: i64 = h.get("n")?;
                    // The index is approximate, and an object being replaced
                    // leaves it for a moment.
                    if n.abs_diff(at) > 3 && !killed() {
                        wrong!("{n} is not next to {at}");
                    }
                    same!(h.get::<&str, _>("note")?, format!("n{n}"), "note");
                    same!(h.id, id(0, n as u64), "id");
                }
                5..=7 => {
                    x.op = "write";
                    x.tried += 1;
                    let seq = x.tried;
                    let props = format!(r#"{{"n":{seq},"note":"{}"}}"#, "b".repeat(x.rng.len(5000)));
                    let oid = id(w, seq as u64);
                    let s = $aw!(c.create(&Object { class: "StLedger", id: &oid, properties: &props, vector: &[seq as f32, w as f32], ..Default::default() }))?;
                    same!(s.id, oid, "the object made");
                    x.acked = seq;
                }
                8 | 9 => {
                    x.op = "batch";
                    let n = 1 + x.rng.below(100) as i64;
                    let mut batch = Batch::new();
                    for seq in x.tried + 1..=x.tried + n {
                        let props = format!(r#"{{"n":{seq},"note":"batch"}}"#);
                        batch.add(&Object { class: "StLedger", id: &id(w, seq as u64), properties: &props, vector: &[seq as f32, w as f32], ..Default::default() })?;
                    }
                    x.tried += n;
                    let last = x.tried;
                    let r = $aw!(c.batch_create(&mut batch))?;
                    if r.failed() > 0 && killed() {
                        return Ok(());
                    }
                    same!(r.failed(), 0, "objects of a batch that failed");
                    x.acked = last;
                }
                10 | 11 => {
                    x.op = "ledger";
                    if x.acked == 0 {
                        return Ok(());
                    }
                    {
                        let Some(o) = $aw!(c.get("StLedger", &id(w, x.acked as u64), "", false))? else {
                            wrong!("acknowledged {} is gone", x.acked)
                        };
                        if !o.properties.contains(&format!("\"n\":{}", x.acked)) {
                            wrong!("object {} is {:.200}", x.acked, o.properties);
                        }
                    }
                    if $aw!(c.exists("StLedger", &id(w, x.tried as u64 + 1), ""))? {
                        wrong!("an object not written is there");
                    }
                }
                12 => {
                    x.op = "refused";
                    match $aw!(c.create(&Object { class: "StDocs", properties: r#"{"n":"x"}"#, ..Default::default() })) {
                        Err(e) if e.is_unprocessable() => {}
                        Err(e) => return Err(e.into()),
                        Ok(_) => wrong!("a bad object was taken"),
                    }
                }
                _ => {
                    x.op = "classes";
                    if !$aw!(c.classes())?.contains("StDocs") {
                        wrong!("no StDocs in the schema");
                    }
                }
            }
            Ok(())
        }
    };
}

mod b {
    ops!(; now; dbio_weaviate);
}
mod k {
    ops!(async; later; dbio_weaviate::kinetio);
}
