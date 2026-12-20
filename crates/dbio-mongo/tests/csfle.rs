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
