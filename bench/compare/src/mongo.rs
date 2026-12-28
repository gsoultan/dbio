//! MongoDB: dbio, mongodb.

use crate::harness::{kinetio_block_on, tokio_block_on};
use crate::url;
use dbio_mongo::bson::{Array, Doc, Document, FromDoc, Writer};
use dbio_mongo::doc;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Item<'a> {
    #[serde(rename = "_id")]
    id: i32,
    #[serde(borrow)]
    name: &'a str,
    amount: f64,
    #[serde(borrow)]
    tags: [&'a str; 2],
}

#[derive(Serialize, Deserialize)]
struct Owned {
    #[serde(rename = "_id")]
    id: i32,
    name: String,
    amount: f64,
    tags: Vec<String>,
}

const fn item(id: i32) -> Item<'static> {
    Item { id, name: "customer", amount: 1.5, tags: ["a", "b"] }
}

impl Document for Item<'_> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        w.int32("_id", self.id);
        w.string("name", self.name);
        w.double("amount", self.amount);
        w.array("tags", self.tags);
    }
}

impl<'a> Item<'a> {
    fn read(d: Doc<'a>) -> Self {
        let mut tags = [""; 2];
        let a: Array = d.get("tags").unwrap();
        for (t, v) in tags.iter_mut().zip(a.iter_as::<&str>()) {
            *t = v.unwrap();
        }
        Item { id: d.get("_id").unwrap(), name: d.get("name").unwrap(), amount: d.get("amount").unwrap(), tags }
    }
}

impl FromDoc for Owned {
    fn from_doc(d: Doc<'_>) -> dbio_mongo::Result<Self> {
        Ok(Owned { id: d.get("_id")?, name: d.get("name")?, amount: d.get("amount")?, tags: d.get("tags")? })
    }
}

fn fixture(u: &str) {
    let mut c = dbio_mongo::Conn::connect(u).unwrap();
    let mut t = c.collection("cmp", "docs");
    t.delete_many(&doc! {}).unwrap();
    t.insert_many((0..1000).map(item)).unwrap();
}

pub fn run(driver: &str) {
    let u = url("MONGO_URL");
    fixture(&u);
    match driver {
        "dbio" => dbio(&u),
        "dbio-kinetio" => kinetio_block_on(dbio_kinetio(&u)),
        "mongodb" => tokio_block_on(mongodb(&u)),
        _ => panic!("unknown driver {driver}"),
    }
}

macro_rules! dbio_workloads {
    ($c:ident $(, $aw:tt)?) => {
        let mut t = $c.collection("cmp", "docs");
        bench!("FindOne", |_i| {
            let d: Owned = t.find_one_as(&doc! { "_id": 1 })$(.$aw)?.unwrap().unwrap();
            assert!(d.id == 1 && d.name.len() == 8 && d.amount > 1.0 && d.tags.len() == 2);
        });
        bench!("Find1000", |_i| {
            let mut cur = t.find(&doc! {})$(.$aw)?.unwrap();
            let mut n = 0;
            while let Some(d) = cur.next()$(.$aw)?.unwrap() {
                assert_eq!(Item::read(d).tags[1], "b");
                n += 1;
            }
            assert_eq!(n, 1000);
        });
        let mut t = $c.collection("cmp", "sink");
        t.delete_many(&doc! {})$(.$aw)?.unwrap();
        bench!("InsertMany1000", |i| {
            t.delete_many(&doc! {})$(.$aw)?.unwrap();
            let from = (i as i32) * 1000;
            assert_eq!(t.insert_many((from..from + 1000).map(item))$(.$aw)?.unwrap(), 1000);
        });
    };
}

fn dbio(u: &str) {
    let mut c = dbio_mongo::Conn::connect(u).unwrap();
    dbio_workloads!(c);
}

async fn dbio_kinetio(u: &str) {
    let mut c = dbio_mongo::kinetio::Conn::connect(u).await.unwrap();
    dbio_workloads!(c, await);
}

async fn mongodb(u: &str) {
    use mongodb::bson::doc;
    let c = mongodb::Client::with_uri_str(format!("{u}/?directConnection=true&maxPoolSize=1")).await.unwrap();
    let db = c.database("cmp");
    let t = db.collection::<Owned>("docs");
    bench!("FindOne", |_i| {
        let d = t.find_one(doc! { "_id": 1 }).await.unwrap().unwrap();
        assert!(d.id == 1 && d.name.len() == 8 && d.amount > 1.0 && d.tags.len() == 2);
    });
    let t = db.collection::<Item>("docs");
    bench!("Find1000", |_i| {
        let mut cur = t.find(doc! {}).await.unwrap();
        let mut n = 0;
        while cur.advance().await.unwrap() {
            assert_eq!(cur.deserialize_current().unwrap().tags[1], "b");
            n += 1;
        }
        assert_eq!(n, 1000);
    });
    let t = db.collection::<Item>("sink");
    t.delete_many(doc! {}).await.unwrap();
    bench!("InsertMany1000", |i| {
        t.delete_many(doc! {}).await.unwrap();
        let from = (i as i32) * 1000;
        let r = t.insert_many((from..from + 1000).map(item)).await.unwrap();
        assert_eq!(r.inserted_ids.len(), 1000);
    });
}
