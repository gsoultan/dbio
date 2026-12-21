//! Client-side field level encryption against a live server: MONGO_URL,
//! skipped without it. Any server works, standalone included: the
//! encryption is done by the client.

use dbio_mongo::bson::{Binary, Bson};
use dbio_mongo::csfle::{Algorithm, ClientEncryption};
use dbio_mongo::{Conn, Error, doc};

const DB: &str = "dbio_test";
const MASTER: [u8; 96] = [0x5a; 96];

fn url() -> Option<String> {
    std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty())
}

fn name(what: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("{what}_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn encrypts_stores_finds_and_decrypts() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let vault = format!("{DB}.{}", name("vault"));
    let people = name("people");
    let mut ce = ClientEncryption::new(&vault, MASTER).unwrap();
    let key = c.create_data_key(&mut ce, &["ssn"]).unwrap();
    assert_eq!(c.data_key_id(&mut ce, "ssn").unwrap(), Some(key));
    assert_eq!(c.data_key_id(&mut ce, "nothing").unwrap(), None);

    let ssn = c.encrypt(&mut ce, "123-45-6789", Algorithm::Deterministic, key).unwrap();
    let pay = c.encrypt(&mut ce, &doc! { "salary": 100_000i64, "bonus": 5.5 }, Algorithm::Random, key).unwrap();
    c.collection(DB, &people).insert_one(&doc! { "_id": 1, "name": "Ann", "ssn": &ssn, "pay": &pay }).unwrap();

    // A deterministic value is found by its ciphertext.
    let again = c.encrypt(&mut ce, "123-45-6789", Algorithm::Deterministic, key).unwrap();
    assert_eq!(again, ssn);
    let mut coll = c.collection(DB, &people);
    let found = coll.find_one(&doc! { "ssn": &again }).unwrap().unwrap();
    let ssn_bin: Binary<'_> = found.get("ssn").unwrap();
    assert_eq!(ssn_bin.subtype, 6);
    let pay_bin = found.get::<Binary<'_>>("pay").unwrap().bytes.to_vec();
    let ssn_bin = ssn_bin.bytes.to_vec();

    // A second client with only the master key reads the keys from the vault.
    let mut other = ClientEncryption::new(&vault, MASTER).unwrap();
    let plain = c.decrypt(&mut other, Binary { subtype: 6, bytes: &ssn_bin }).unwrap();
    assert_eq!(plain.value().unwrap(), Bson::String("123-45-6789"));
    assert_eq!(plain.get::<&str>().unwrap(), "123-45-6789");
    let pay = c.decrypt(&mut other, Binary { subtype: 6, bytes: &pay_bin }).unwrap();
    let d: dbio_mongo::bson::Doc<'_> = pay.get().unwrap();
    assert_eq!(d.get::<i64>("salary").unwrap(), 100_000);
    assert_eq!(d.get::<f64>("bonus").unwrap(), 5.5);

    // The wrong master key cannot unwrap the data key.
    let mut wrong = ClientEncryption::new(&vault, [1; 96]).unwrap();
    assert!(c.decrypt(&mut wrong, Binary { subtype: 6, bytes: &ssn_bin }).is_err());
    // A key the vault does not have.
    let mut bad = ssn_bin.clone();
    bad[1] ^= 0xff;
    assert!(matches!(c.decrypt(&mut other, Binary { subtype: 6, bytes: &bad }), Err(Error::Config(_))));
    // Not an encrypted value.
    assert!(matches!(c.decrypt(&mut other, Binary { subtype: 0, bytes: &ssn_bin }), Err(Error::Usage(_))));
    // The connection is still good.
    c.ping().unwrap();
}

#[cfg(feature = "kinetio")]
#[test]
fn kinetio_encrypts_and_decrypts() {
    let Some(u) = url() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_mongo::kinetio::Conn::connect(&u).await.unwrap();
        let mut ce = ClientEncryption::new(&format!("{DB}.{}", name("vault")), MASTER).unwrap();
        let key = c.create_data_key(&mut ce, &[]).await.unwrap();
        let e = c.encrypt(&mut ce, &42i32, Algorithm::Random, key).await.unwrap();
        let mut fresh = ClientEncryption::new(&format!("{DB}.x"), MASTER).unwrap();
        // A client whose vault lacks the key.
        assert!(c.decrypt(&mut fresh, e.binary()).await.is_err());
        let d = c.decrypt(&mut ce, e.binary()).await.unwrap();
        assert_eq!(d.value().unwrap(), Bson::Int32(42));
    });
}

fn cryptd_url() -> Option<String> {
    std::env::var("MONGOCRYPTD_URL").ok().filter(|u| !u.is_empty())
}

fn ssn_schema(key: &dbio_mongo::csfle::KeyId) -> dbio_mongo::bson::DocBuf {
    let k = Binary { subtype: 4, bytes: key };
    dbio_mongo::bson::DocBuf::from_doc(&doc! {
        "bsonType": "object",
        "properties": {
            "ssn": { "encrypt": { "keyId": [k], "bsonType": "string",
                "algorithm": "AEAD_AES_256_CBC_HMAC_SHA_512-Deterministic" } },
            "pay": { "encrypt": { "keyId": "/payKey",
                "algorithm": "AEAD_AES_256_CBC_HMAC_SHA_512-Random" } },
        },
    })
    .unwrap()
}

/// Automatic encryption: MONGO_URL and MONGOCRYPTD_URL (mongocryptd from
/// MongoDB Enterprise), skipped without them.
#[test]
fn automatic_encryption_with_mongocryptd() {
    use dbio_mongo::auto::AutoEncryption;
    let (Some(u), Some(cu)) = (url(), cryptd_url()) else { return };
    let mut c = Conn::connect(&u).unwrap();
    let mut cryptd = Conn::connect(&cu).unwrap();
    let vault = format!("{DB}.{}", name("vault"));
    let people = name("people");
    let mut ce = ClientEncryption::new(&vault, MASTER).unwrap();
    let ssn_key = c.create_data_key(&mut ce, &["ssn"]).unwrap();
    c.create_data_key(&mut ce, &["pay"]).unwrap();
    // A fresh client: keys come from the vault.
    let mut ae = AutoEncryption::new(ClientEncryption::new(&vault, MASTER).unwrap());
    ae.schema(&format!("{DB}.{people}"), &ssn_schema(&ssn_key)).unwrap();

    let r = c
        .run_encrypted(
            &mut ae,
            &mut cryptd,
            DB,
            &doc! {
                "insert": &people,
                "documents": [
                    { "_id": 1, "name": "Ann", "ssn": "123-45-6789", "payKey": "pay", "pay": { "salary": 100i64 } },
                    { "_id": 2, "name": "Bob", "ssn": "987-65-4321", "payKey": "pay", "pay": { "salary": 90i64 } },
                ],
            },
        )
        .unwrap();
    assert_eq!(r.get::<i32>("n").unwrap(), 2);

    // Stored encrypted.
    let mut coll = c.collection(DB, &people);
    let raw = coll.find_one(&doc! { "_id": 1 }).unwrap().unwrap();
    assert_eq!(raw.get::<Binary<'_>>("ssn").unwrap().subtype, 6);
    assert_eq!(raw.get::<Binary<'_>>("pay").unwrap().subtype, 6);
    assert_eq!(raw.get::<&str>("name").unwrap(), "Ann");

    // Found by the deterministic field, read back decrypted.
    for _ in 0..3 {
        let r = c
            .run_encrypted(&mut ae, &mut cryptd, DB, &doc! { "find": &people, "filter": { "ssn": "987-65-4321" } })
            .unwrap();
        let cursor: dbio_mongo::bson::Doc<'_> = r.get("cursor").unwrap();
        let batch: dbio_mongo::bson::Array<'_> = cursor.get("firstBatch").unwrap();
        assert_eq!(batch.len(), 1);
        let d = batch.docs().next().unwrap().unwrap();
        assert_eq!(d.get::<&str>("name").unwrap(), "Bob");
        assert_eq!(d.get::<&str>("ssn").unwrap(), "987-65-4321");
        let pay: dbio_mongo::bson::Doc<'_> = d.get("pay").unwrap();
        assert_eq!(pay.get::<i64>("salary").unwrap(), 90);
    }
    // A random field cannot be queried: mongocryptd says so.
    let e = c.run_encrypted(&mut ae, &mut cryptd, DB, &doc! { "find": &people, "filter": { "pay": 1 } }).unwrap_err();
    assert!(matches!(e, Error::Db(_)), "{e}");
    // Updates and aggregates are marked too.
    let r = c
        .run_encrypted(
            &mut ae,
            &mut cryptd,
            DB,
            &doc! {
                "update": &people,
                "updates": [ { "q": { "ssn": "123-45-6789" }, "u": { "$set": { "ssn": "111-11-1111" } } } ],
            },
        )
        .unwrap();
    assert_eq!(r.get::<i32>("nModified").unwrap(), 1);
    let r = c
        .run_encrypted(
            &mut ae,
            &mut cryptd,
            DB,
            &doc! {
                "aggregate": &people, "pipeline": [ { "$match": { "ssn": "111-11-1111" } } ], "cursor": {},
            },
        )
        .unwrap();
    let d =
        r.get::<dbio_mongo::bson::Doc<'_>>("cursor").unwrap().get::<dbio_mongo::bson::Array<'_>>("firstBatch").unwrap();
    assert_eq!(d.docs().next().unwrap().unwrap().get::<&str>("ssn").unwrap(), "111-11-1111");
    // A command mongocryptd is not asked about: its reply is still decrypted.
    let r = c.run_encrypted(&mut ae, &mut cryptd, DB, &doc! { "ping": 1 }).unwrap();
    assert_eq!(r.get::<f64>("ok").unwrap(), 1.0);

    // A collection whose validator holds the schema: read from the server.
    let remote = name("remote");
    c.run_command(DB, &doc! { "create": &remote, "validator": { "$jsonSchema": &ssn_schema(&ssn_key) } }).unwrap();
    c.run_encrypted(
        &mut ae,
        &mut cryptd,
        DB,
        &doc! {
            "insert": &remote, "documents": [ { "_id": 1, "ssn": "555-55-5555", "payKey": "pay", "pay": 1i32 } ],
        },
    )
    .unwrap();
    let mut coll = c.collection(DB, &remote);
    let raw = coll.find_one(&doc! { "_id": 1 }).unwrap().unwrap();
    assert_eq!(raw.get::<Binary<'_>>("ssn").unwrap().subtype, 6);
    // A collection without a schema is sent as it is.
    let plain = name("plain");
    c.run_encrypted(&mut ae, &mut cryptd, DB, &doc! { "insert": &plain, "documents": [ { "ssn": "x" } ] }).unwrap();
    let mut coll = c.collection(DB, &plain);
    let raw = coll.find_one(&doc! {}).unwrap().unwrap();
    assert_eq!(raw.get::<&str>("ssn").unwrap(), "x");
    // A key name the vault lacks.
    let e = c
        .run_encrypted(
            &mut ae,
            &mut cryptd,
            DB,
            &doc! {
                "insert": &people, "documents": [ { "_id": 9, "ssn": "1", "payKey": "nobody", "pay": 1i32 } ],
            },
        )
        .unwrap_err();
    assert!(matches!(e, Error::Config(_)), "{e}");
    c.ping().unwrap();
}

#[cfg(feature = "kinetio")]
#[test]
fn kinetio_automatic_encryption() {
    use dbio_mongo::auto::AutoEncryption;
    let (Some(u), Some(cu)) = (url(), cryptd_url()) else { return };
    kinetio::block_on(async move {
        let mut c = dbio_mongo::kinetio::Conn::connect(&u).await.unwrap();
        let mut cryptd = dbio_mongo::kinetio::Conn::connect(&cu).await.unwrap();
        let vault = format!("{DB}.{}", name("vault"));
        let people = name("people");
        let mut ce = ClientEncryption::new(&vault, MASTER).unwrap();
        let key = c.create_data_key(&mut ce, &["pay"]).await.unwrap();
        let mut ae = AutoEncryption::new(ce);
        ae.schema(&format!("{DB}.{people}"), &ssn_schema(&key)).unwrap();
        c.run_encrypted(&mut ae, &mut cryptd, DB, &doc! { "insert": &people, "documents": [ { "ssn": "1-2-3" } ] })
            .await
            .unwrap();
        let r = c
            .run_encrypted(&mut ae, &mut cryptd, DB, &doc! { "find": &people, "filter": { "ssn": "1-2-3" } })
            .await
            .unwrap();
        let s = r.to_string();
        assert!(s.contains("1-2-3"), "{s}");
    });
}
