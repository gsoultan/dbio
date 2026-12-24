//! The KMIP KMS provider against a KMIP server (PyKMIP, as the MongoDB
//! drivers test with) and a MongoDB server for the key vault: MONGO_URL,
//! KMIP_ENDPOINT (`host:port`), KMIP_CA (the server's CA, PEM) and
//! KMIP_CERT (the client's certificate and key, PEM). Skipped without them.

use dbio_mongo::bson::Bson;
use dbio_mongo::csfle::{Algorithm, ClientEncryption, KmsProviders, MasterKey};
use dbio_mongo::{Conn, Error};
use std::time::Duration;

const DB: &str = "dbio_test";

struct Env {
    mongo: String,
    endpoint: String,
    ca: String,
    cert: String,
}

fn env() -> Option<Env> {
    let v = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    Some(Env { mongo: v("MONGO_URL")?, endpoint: v("KMIP_ENDPOINT")?, ca: v("KMIP_CA")?, cert: v("KMIP_CERT")? })
}

fn providers(e: &Env) -> KmsProviders {
    KmsProviders::new().kmip(&e.endpoint).kmip_client_cert(&e.cert, &e.cert).tls_ca(&e.ca)
}

fn name(what: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("{what}_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn kmip_master_keys_wrap_and_unwrap_data_keys() {
    let Some(env) = env() else { return };
    let mut c = Conn::connect(&env.mongo).unwrap();
    let vault = format!("{DB}.{}", name("vault"));
    let mut ce = ClientEncryption::with_kms(&vault, providers(&env)).unwrap();
    let mut ids = Vec::new();
    for (i, m) in [MasterKey::kmip(), MasterKey::kmip().delegated()].iter().enumerate() {
        let alt = format!("k{i}");
        let key = c.create_data_key_with(&mut ce, m, &[&alt]).unwrap();
        let e = c.encrypt(&mut ce, "secret value", Algorithm::Deterministic, key).unwrap();
        // A second client unwraps the key through the KMIP server.
        let mut other = ClientEncryption::with_kms(&vault, providers(&env)).unwrap();
        let d = c.decrypt(&mut other, e.binary()).unwrap();
        assert_eq!(d.value().unwrap(), Bson::String("secret value"));
        // The vault holds the id the server gave the master key.
        let found = c
            .run_command(DB, &dbio_mongo::doc! { "find": &vault[DB.len() + 1..], "filter": { "keyAltNames": &alt } })
            .unwrap()
            .to_doc_buf();
        let s = found.to_string();
        assert!(s.contains("\"provider\": \"kmip\"") && s.contains("\"keyId\""), "{s}");
        assert_eq!(s.contains("\"delegated\": true"), i == 1, "{s}");
        let at = s.find("\"keyId\": \"").unwrap() + 10;
        ids.push(s[at..at + s[at..].find('"').unwrap()].to_owned());
    }
    // A master key named by its id wraps a second data key with it.
    for (i, id) in ids.iter().enumerate() {
        let mut m = MasterKey::kmip().key_id(id).endpoint(&env.endpoint);
        if i == 1 {
            m = m.delegated();
        }
        let key = c.create_data_key_with(&mut ce, &m, &[]).unwrap();
        let e = c.encrypt(&mut ce, &42i64, Algorithm::Random, key).unwrap();
        let mut other = ClientEncryption::with_kms(&vault, providers(&env)).unwrap();
        assert_eq!(c.decrypt(&mut other, e.binary()).unwrap().value().unwrap(), Bson::Int64(42));
    }
}

#[test]
fn kmip_failures_are_errors() {
    let Some(env) = env() else { return };
    let mut c = Conn::connect(&env.mongo).unwrap();
    let vault = format!("{DB}.{}", name("vault"));
    let mut ce = ClientEncryption::with_kms(&vault, providers(&env)).unwrap();
    // An object the server does not have.
    let e = c.create_data_key_with(&mut ce, &MasterKey::kmip().key_id("no-such-object"), &[]).unwrap_err();
    assert!(matches!(e, Error::Kms(_)), "{e}");
    // No provider set.
    let mut none = ClientEncryption::with_kms(&vault, KmsProviders::new()).unwrap();
    assert!(matches!(c.create_data_key_with(&mut none, &MasterKey::kmip(), &[]), Err(Error::Config(_))));
    // Not over plain HTTP.
    let m = MasterKey::kmip().endpoint("http://127.0.0.1:1");
    assert!(matches!(c.create_data_key_with(&mut ce, &m, &[]), Err(Error::Config(_))));
    // A server that never answers.
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let mut slow = ClientEncryption::with_kms(&vault, providers(&env).timeout(Duration::from_millis(300))).unwrap();
    let t = std::time::Instant::now();
    assert!(c.create_data_key_with(&mut slow, &MasterKey::kmip().endpoint(&addr), &[]).is_err());
    assert!(t.elapsed() < Duration::from_secs(3));
    drop(l);
}

#[cfg(feature = "kinetio")]
#[test]
fn kinetio_kmip_master_key() {
    let Some(env) = env() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_mongo::kinetio::Conn::connect(&env.mongo).await.unwrap();
        let vault = format!("{DB}.{}", name("vault"));
        let mut ce = ClientEncryption::with_kms(&vault, providers(&env)).unwrap();
        for m in [MasterKey::kmip(), MasterKey::kmip().delegated()] {
            let key = c.create_data_key_with(&mut ce, &m, &[]).await.unwrap();
            let e = c.encrypt(&mut ce, "v", Algorithm::Random, key).await.unwrap();
            let mut other = ClientEncryption::with_kms(&vault, providers(&env)).unwrap();
            assert_eq!(c.decrypt(&mut other, e.binary()).await.unwrap().value().unwrap(), Bson::String("v"));
        }
    });
}
