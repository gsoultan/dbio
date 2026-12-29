//! The AWS, Azure and GCP KMS providers against a fake KMS on 127.0.0.1
//! (plain HTTP), and a MongoDB server for the key vault: MONGO_URL,
//! skipped without it.

use dbio_core::base64;
use dbio_mongo::bson::Bson;
use dbio_mongo::csfle::{Algorithm, ClientEncryption, KmsProviders, MasterKey};
use dbio_mongo::{Conn, Error};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const DB: &str = "dbio_test";

/// A throwaway RSA key made for this test only.
#[cfg(feature = "csfle-gcp")]
const GCP_TEST_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIICdwIBADANBgkqhkiG9w0BAQEFAASCAmEwggJdAgEAAoGBALY6pYp2fydRPDjo
GC9CH8xsBJpY043zw3uJxX8ghbRw0Lxt43MqLsYPtpMv0TwfJ9LZJ00exkmZYMla
FJ1RMxO03aO2JmVm2CeeLpT3hUNzie07Gm3sQkBCEUoRpI4K6xan2+JXpHfSczZU
dsLKY1gQEhxVAcme5dzA0swuz5+hAgMBAAECgYAkYAyPWRwEoyicS2gYduCWE7HP
hY+lNFV/IX804y8NV7+y/VR7tp3jl1tgghkIIUf3xLUdpdj69Azn5H1c8cp5/FC1
Gn5F52wgZf0TYIKh3q3IHeT9OwHeBnzpgPFNcYyMKK6AvCH7YDM21AIiHnGalRKH
tnC+UCS19fRAUyJngQJBANu1tX2mQH8c0ubyyVOlGbDofhAYHQj4PC6ruKDThgKL
dA6I3BzxS6jlbXyIbW7PktrHz4qDs72A1VjpD2U2XMkCQQDUVBbcf/rWjLir2tMV
nBhbgmvtCEgzB8ZPOFM26oCjegULofoBgXAkGibKDrKmnBYrwgvNp1xtrvVFqdHv
FBAZAkAh95G7fzxxam9grSBbAidaplb2/gNfI6GKRZohoxIQyqaCqL3+638a+X1X
x2/DteuqT0HS1FGxdn2FZWKv7xuhAkEAtwcJceeMJVfGdLW7kXwt7uv89qVV/08r
XeySptr8Km8rXDyzEosuTKCSYUjMLRyNbAjoPc2Puii/2t4pTiqAOQJBALMruZFL
En8KeiWZHcIEfqrMc7fFJZjsGaOExD5hat0BWML4ygcQ78HtAzUSJyuN5+WEaG+P
l7e0Jk2zMezoPHY=
-----END PRIVATE KEY-----";

fn url() -> Option<String> {
    std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty())
}

fn name(what: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("{what}_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

/// What the fake KMS was asked: request line and headers, lower case.
type Log = Arc<Mutex<Vec<String>>>;

fn field<'a>(body: &'a str, key: &str) -> Option<&'a str> {
    let at = body.find(&format!("\"{key}\":\""))? + key.len() + 4;
    let rest = body.get(at..)?;
    rest.get(..rest.find('"')?)
}

fn unb64url(s: &str) -> Vec<u8> {
    let mut t: String = s.replace('-', "+").replace('_', "/");
    while !t.len().is_multiple_of(4) {
        t.push('=');
    }
    base64::decode(t.as_bytes()).unwrap()
}

fn b64url(b: &[u8]) -> String {
    let mut s = String::new();
    base64::encode(b, &mut s);
    s.trim_end_matches('=').replace('+', "-").replace('/', "_")
}

/// Answers one request: wraps by prefixing "wrapped:", unwraps by taking
/// it off; tokens for anyone; status 400 for a key named "refused".
fn answer(head: &str, body: &str) -> (u16, String) {
    let line = head.lines().next().unwrap_or_default();
    let lower = head.to_ascii_lowercase();
    let wrap = |p: &[u8]| [b"wrapped:".as_slice(), p].concat();
    let unwrap = |c: &[u8]| c.strip_prefix(b"wrapped:".as_slice()).map(<[u8]>::to_vec);
    let b64 = |b: &[u8]| {
        let mut s = String::new();
        base64::encode(b, &mut s);
        s
    };
    if body.contains("refused") {
        return (400, r#"{"__type":"NotFoundException","message":"no such key: refused"}"#.into());
    }
    if lower.contains("x-amz-target: trentservice.encrypt") {
        let p = base64::decode(field(body, "Plaintext").unwrap().as_bytes()).unwrap();
        return (200, format!(r#"{{"CiphertextBlob":"{}","KeyId":"k"}}"#, b64(&wrap(&p))));
    }
    if lower.contains("x-amz-target: trentservice.decrypt") {
        let c = base64::decode(field(body, "CiphertextBlob").unwrap().as_bytes()).unwrap();
        return match unwrap(&c) {
            Some(p) => (200, format!(r#"{{"Plaintext":"{}"}}"#, b64(&p))),
            None => (400, r#"{"message":"bad ciphertext"}"#.into()),
        };
    }
    if line.contains("/oauth2/v2.0/token") || line.starts_with("POST /token ") {
        return (200, r#"{"token_type":"Bearer","expires_in":3599,"access_token":"tok-1"}"#.into());
    }
    if line.contains("/wrapkey?") {
        let p = unb64url(field(body, "value").unwrap());
        return (200, format!(r#"{{"kid":"k","value":"{}"}}"#, b64url(&wrap(&p))));
    }
    if line.contains("/unwrapkey?") {
        let c = unb64url(field(body, "value").unwrap());
        return (200, format!(r#"{{"kid":"k","value":"{}"}}"#, b64url(&unwrap(&c).unwrap())));
    }
    if line.contains(":encrypt ") {
        let p = base64::decode(field(body, "plaintext").unwrap().as_bytes()).unwrap();
        return (200, format!(r#"{{"name":"k","ciphertext":"{}"}}"#, b64(&wrap(&p))));
    }
    if line.contains(":decrypt ") {
        let c = base64::decode(field(body, "ciphertext").unwrap().as_bytes()).unwrap();
        return (200, format!(r#"{{"plaintext":"{}"}}"#, b64(&unwrap(&c).unwrap())));
    }
    (404, r#"{"error":{"code":404,"message":"no route"}}"#.into())
}

fn serve(mut s: TcpStream, log: &Log) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let (head, body) = loop {
        let n = s.read(&mut chunk).unwrap_or(0);
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
        let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
        let head = String::from_utf8_lossy(&buf[..end]).into_owned();
        let len = head
            .lines()
            .find_map(|l| {
                l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);
        if buf.len() >= end + 4 + len {
            break (head, String::from_utf8_lossy(&buf[end + 4..end + 4 + len]).into_owned());
        }
    };
    log.lock().unwrap().push(head.to_ascii_lowercase());
    let (status, resp) = answer(&head, &body);
    // Chunked, in two pieces, to read it as a real server sends it.
    let (a, b) = resp.split_at(resp.len() / 2);
    let msg = format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{a}\r\n{:x}\r\n{b}\r\n0\r\n\r\n",
        a.len(),
        b.len()
    );
    let _ = s.write_all(msg.as_bytes());
}

/// A fake KMS: its address and what it was asked.
fn fake_kms() -> (String, Log) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", l.local_addr().unwrap());
    let log: Log = Arc::default();
    let log2 = log.clone();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            serve(s, &log2);
        }
    });
    (addr, log)
}

fn providers(kms: &str) -> KmsProviders {
    let host = kms.trim_start_matches("http://");
    KmsProviders::new()
        .aws_session("AKIDTEST", "secret", "session-token")
        .azure("tenant-1", "client-1", "s3cr3t&=")
        .azure_identity_endpoint(&format!("http://{host}"))
        .gcp_token("gcp-token")
        .timeout(Duration::from_secs(5))
}

#[test]
fn cloud_master_keys_wrap_and_unwrap_data_keys() {
    let Some(u) = url() else { return };
    let (kms, log) = fake_kms();
    let mut c = Conn::connect(&u).unwrap();
    let vault = format!("{DB}.{}", name("vault"));
    let masters = [
        MasterKey::aws("us-east-1", "arn:aws:kms:us-east-1:1:key/k").endpoint(&kms),
        MasterKey::azure(&kms, "key-1").version("v1"),
        MasterKey::gcp("proj", "global", "ring", "key").endpoint(&kms),
    ];
    let mut ce = ClientEncryption::with_kms(&vault, providers(&kms)).unwrap();
    for (i, m) in masters.iter().enumerate() {
        let alt = format!("k{i}");
        let key = c.create_data_key_with(&mut ce, m, &[&alt]).unwrap();
        let e = c.encrypt(&mut ce, "secret value", Algorithm::Deterministic, key).unwrap();
        // A second client unwraps the key through the KMS.
        let mut other = ClientEncryption::with_kms(&vault, providers(&kms)).unwrap();
        let d = c.decrypt(&mut other, e.binary()).unwrap();
        assert_eq!(d.value().unwrap(), Bson::String("secret value"));
        assert_eq!(c.data_key_id(&mut other, &alt).unwrap(), Some(key));
        // The vault holds the provider's ciphertext and the master key.
        let found = c
            .run_command(DB, &dbio_mongo::doc! { "find": &vault[DB.len() + 1..], "filter": { "keyAltNames": &alt } })
            .unwrap()
            .to_doc_buf();
        let s = found.to_string();
        assert!(s.contains(m.provider()), "{s}");
    }
    let log = log.lock().unwrap().clone();
    let aws: Vec<_> = log.iter().filter(|h| h.contains("x-amz-target")).collect();
    assert_eq!(aws.len(), 2);
    for h in &aws {
        assert!(h.contains("authorization: aws4-hmac-sha256 credential=akidtest/"), "{h}");
        assert!(h.contains("/us-east-1/kms/aws4_request, signedheaders=content-type;host;x-amz-date;x-amz-security-token;x-amz-target, signature="));
        assert!(h.contains("x-amz-security-token: session-token"));
    }
    // One token per client, kept for its later calls.
    let tokens: Vec<_> = log.iter().filter(|h| h.contains("/oauth2/v2.0/token")).collect();
    assert_eq!(tokens.len(), 2, "{tokens:#?}");
    assert!(tokens[0].starts_with("post /tenant-1/oauth2/v2.0/token http/1.1"));
    assert!(
        log.iter().any(|h| h.starts_with("post /keys/key-1/v1/wrapkey?api-version=7.4")
            && h.contains("authorization: bearer tok-1"))
    );
    assert!(
        log.iter()
            .any(|h| h.starts_with("post /v1/projects/proj/locations/global/keyrings/ring/cryptokeys/key:encrypt")
                && h.contains("authorization: bearer gcp-token"))
    );
}

#[test]
fn kms_failures_are_errors() {
    let Some(u) = url() else { return };
    let (kms, _) = fake_kms();
    let mut c = Conn::connect(&u).unwrap();
    let vault = format!("{DB}.{}", name("vault"));
    let mut ce = ClientEncryption::with_kms(&vault, providers(&kms)).unwrap();
    // The KMS refuses.
    let e = c.create_data_key_with(&mut ce, &MasterKey::aws("us-east-1", "refused").endpoint(&kms), &[]).unwrap_err();
    assert!(matches!(&e, Error::Kms(m) if m.contains("400") && m.contains("no such key")), "{e}");
    // A provider without credentials.
    let mut local = ClientEncryption::new(&vault, [1; 96]).unwrap();
    let e = c.create_data_key_with(&mut local, &MasterKey::gcp("p", "l", "r", "k"), &[]).unwrap_err();
    assert!(matches!(e, Error::Config(_)), "{e}");
    // Nothing listening.
    let closed = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    assert!(matches!(
        c.create_data_key_with(&mut ce, &MasterKey::aws("r", "k").endpoint(&dead), &[]),
        Err(Error::Io(_))
    ));
    // A KMS that goes silent: bounded by the timeout.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", silent.local_addr().unwrap());
    let held = std::thread::spawn(move || {
        let s = silent.accept();
        std::thread::sleep(Duration::from_secs(3));
        drop(s);
    });
    let mut slow = ClientEncryption::with_kms(&vault, providers(&kms).timeout(Duration::from_millis(300))).unwrap();
    let t = std::time::Instant::now();
    let r = c.create_data_key_with(&mut slow, &MasterKey::aws("r", "k").endpoint(&addr), &[]);
    assert!(matches!(r, Err(Error::Io(_))), "{r:?}");
    assert!(t.elapsed() < Duration::from_secs(2));
    drop(held);
    // A bad endpoint.
    assert!(matches!(
        c.create_data_key_with(&mut ce, &MasterKey::aws("r", "k").endpoint("h/x"), &[]),
        Err(Error::Config(_))
    ));
    c.ping().unwrap();
}

#[cfg(feature = "csfle-gcp")]
#[test]
fn gcp_service_account_gets_a_token() {
    let Some(u) = url() else { return };
    let (kms, log) = fake_kms();
    let mut c = Conn::connect(&u).unwrap();
    let vault = format!("{DB}.{}", name("vault"));
    let p = KmsProviders::new()
        .gcp("svc@proj.iam.gserviceaccount.com", GCP_TEST_KEY.as_bytes())
        .unwrap()
        .gcp_auth_endpoint(&kms);
    let mut ce = ClientEncryption::with_kms(&vault, p).unwrap();
    let key =
        c.create_data_key_with(&mut ce, &MasterKey::gcp("proj", "global", "ring", "key").endpoint(&kms), &[]).unwrap();
    let e = c.encrypt(&mut ce, &7i64, Algorithm::Random, key).unwrap();
    assert_eq!(c.decrypt(&mut ce, e.binary()).unwrap().value().unwrap(), Bson::Int64(7));
    let log = log.lock().unwrap();
    assert!(log.iter().any(|h| h.starts_with("post /token http/1.1")));
    assert!(log.iter().any(|h| h.contains("authorization: bearer tok-1")));
    assert!(KmsProviders::new().gcp("x", b"not a key").is_err());
}

#[cfg(feature = "kinetio")]
#[test]
fn kinetio_cloud_master_key() {
    let Some(u) = url() else { return };
    let (kms, _) = fake_kms();
    kinetio::block_on(async move {
        let mut c = dbio_mongo::kinetio::Conn::connect(&u).await.unwrap();
        let vault = format!("{DB}.{}", name("vault"));
        let mut ce = ClientEncryption::with_kms(&vault, providers(&kms)).unwrap();
        let m = MasterKey::azure(&kms, "key-1");
        let key = c.create_data_key_with(&mut ce, &m, &[]).await.unwrap();
        let e = c.encrypt(&mut ce, "v", Algorithm::Random, key).await.unwrap();
        let mut other = ClientEncryption::with_kms(&vault, providers(&kms)).unwrap();
        assert_eq!(c.decrypt(&mut other, e.binary()).await.unwrap().value().unwrap(), Bson::String("v"));
    });
}
