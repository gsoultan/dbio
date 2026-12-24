//! The `kmip` KMS provider: a key manager spoken to in KMIP, its binary
//! TTLV messages over TLS with a client certificate.
//!
//! As libmongocrypt does, a data key of a [`MasterKey::Kmip`] key is
//! wrapped one of two ways. By default the KMIP server holds a 96-byte
//! secret (a `SecretData` object, registered and activated by
//! [`create_data_key`](crate::Conn::create_data_key) when no key id is
//! given), which the client gets and wraps with as the `local` provider
//! does. A [`delegated`](MasterKey::delegated) key is an AES-256 key the
//! server creates and keeps, and wraps and unwraps with itself (`Encrypt`
//! and `Decrypt`, CBC with a random IV, which is stored before the
//! ciphertext).
//!
//! Each operation is one request on a TLS connection of its own, bounded
//! by [`KmsProviders::timeout`], its response read up to 1 MiB.

use crate::error::{Error, Result};
use crate::kms::{Endpoint, KmsProviders, MasterKey};
use dbio_core::connect::Connect;
use dbio_core::transport;
use std::time::Instant;

/// The KMIP port.
const PORT: u16 = 5696;
/// The largest response taken.
const MAX_RESPONSE: usize = 1 << 20;

// Tags.
const REQUEST_MESSAGE: u32 = 0x42_0078;
const REQUEST_HEADER: u32 = 0x42_0077;
const PROTOCOL_VERSION: u32 = 0x42_0069;
const VERSION_MAJOR: u32 = 0x42_006A;
const VERSION_MINOR: u32 = 0x42_006B;
const BATCH_COUNT: u32 = 0x42_000D;
const BATCH_ITEM: u32 = 0x42_000F;
const OPERATION: u32 = 0x42_005C;
const REQUEST_PAYLOAD: u32 = 0x42_0079;
const OBJECT_TYPE: u32 = 0x42_0057;
const TEMPLATE_ATTRIBUTE: u32 = 0x42_0091;
const ATTRIBUTE: u32 = 0x42_0008;
const ATTRIBUTE_NAME: u32 = 0x42_000A;
const ATTRIBUTE_VALUE: u32 = 0x42_000B;
const SECRET_DATA: u32 = 0x42_0085;
const SECRET_DATA_TYPE: u32 = 0x42_0086;
const KEY_BLOCK: u32 = 0x42_0040;
const KEY_FORMAT_TYPE: u32 = 0x42_0042;
const KEY_VALUE: u32 = 0x42_0045;
const KEY_MATERIAL: u32 = 0x42_0043;
const UNIQUE_IDENTIFIER: u32 = 0x42_0094;
const CRYPTOGRAPHIC_PARAMETERS: u32 = 0x42_002B;
const BLOCK_CIPHER_MODE: u32 = 0x42_0011;
const PADDING_METHOD: u32 = 0x42_005F;
const CRYPTOGRAPHIC_ALGORITHM: u32 = 0x42_0028;
const RANDOM_IV: u32 = 0x42_00C5;
const DATA: u32 = 0x42_00C2;
const IV_COUNTER_NONCE: u32 = 0x42_003D;
const RESPONSE_MESSAGE: u32 = 0x42_007B;
const RESPONSE_PAYLOAD: u32 = 0x42_007C;
const RESULT_STATUS: u32 = 0x42_007F;
const RESULT_REASON: u32 = 0x42_007E;
const RESULT_MESSAGE: u32 = 0x42_007D;
const SYMMETRIC_KEY: u32 = 0x42_008F;

// Item types.
const STRUCTURE: u8 = 0x01;
const INTEGER: u8 = 0x02;
const ENUMERATION: u8 = 0x05;
const BOOLEAN: u8 = 0x06;
const TEXT: u8 = 0x07;
const BYTES: u8 = 0x08;

/// The operations used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Create = 0x01,
    Register = 0x03,
    Get = 0x0A,
    Activate = 0x12,
    Encrypt = 0x1F,
    Decrypt = 0x20,
}

// ---- TTLV writing ---------------------------------------------------------------

/// Writes a KMIP message.
struct Writer {
    b: Vec<u8>,
    /// Where each open structure's length goes.
    open: Vec<usize>,
}

impl Writer {
    fn new() -> Self {
        Writer { b: Vec::with_capacity(256), open: Vec::with_capacity(8) }
    }

    fn head(&mut self, tag: u32, typ: u8, len: u32) {
        let t = tag.to_be_bytes();
        self.b.extend_from_slice(t.get(1..).unwrap_or_default());
        self.b.push(typ);
        self.b.extend_from_slice(&len.to_be_bytes());
    }

    fn begin(&mut self, tag: u32) {
        self.head(tag, STRUCTURE, 0);
        self.open.push(self.b.len());
    }

    fn end(&mut self) {
        if let Some(at) = self.open.pop() {
            let n = u32::try_from(self.b.len() - at).unwrap_or(u32::MAX);
            if let Some(l) = self.b.get_mut(at - 4..at) {
                l.copy_from_slice(&n.to_be_bytes());
            }
        }
    }

    fn int(&mut self, tag: u32, typ: u8, v: u32) {
        self.head(tag, typ, 4);
        self.b.extend_from_slice(&v.to_be_bytes());
        self.b.extend_from_slice(&[0; 4]);
    }

    fn integer(&mut self, tag: u32, v: u32) {
        self.int(tag, INTEGER, v);
    }

    fn enumeration(&mut self, tag: u32, v: u32) {
        self.int(tag, ENUMERATION, v);
    }

    fn boolean(&mut self, tag: u32, v: bool) {
        self.head(tag, BOOLEAN, 8);
        self.b.extend_from_slice(&u64::from(v).to_be_bytes());
    }

    fn bytes(&mut self, tag: u32, typ: u8, v: &[u8]) -> Result<()> {
        let n = u32::try_from(v.len()).map_err(|_| Error::Usage("a KMIP value over 4 GiB"))?;
        self.head(tag, typ, n);
        self.b.extend_from_slice(v);
        self.b.resize(self.b.len() + (8 - v.len() % 8) % 8, 0);
        Ok(())
    }

    fn text(&mut self, tag: u32, v: &str) -> Result<()> {
        self.bytes(tag, TEXT, v.as_bytes())
    }

    fn attribute(&mut self, name: &str, typ: u8, v: u32) -> Result<()> {
        self.begin(ATTRIBUTE);
        self.text(ATTRIBUTE_NAME, name)?;
        self.int(ATTRIBUTE_VALUE, typ, v);
        self.end();
        Ok(())
    }

    /// A request of one operation: the header, and the batch item open at
    /// its payload.
    fn request(op: Operation, minor: u32) -> Self {
        let mut w = Writer::new();
        w.begin(REQUEST_MESSAGE);
        w.begin(REQUEST_HEADER);
        w.begin(PROTOCOL_VERSION);
        w.integer(VERSION_MAJOR, 1);
        w.integer(VERSION_MINOR, minor);
        w.end();
        w.integer(BATCH_COUNT, 1);
        w.end();
        w.begin(BATCH_ITEM);
        w.enumeration(OPERATION, op as u32);
        w.begin(REQUEST_PAYLOAD);
        w
    }

    fn finish(mut self) -> Vec<u8> {
        while !self.open.is_empty() {
            self.end();
        }
        self.b
    }
}

/// Registers a 96-byte secret.
fn register(secret: &[u8]) -> Result<Vec<u8>> {
    let mut w = Writer::request(Operation::Register, 0);
    w.enumeration(OBJECT_TYPE, 7); // Secret Data
    w.begin(TEMPLATE_ATTRIBUTE);
    // Not used for cryptography on the server.
    w.attribute("Cryptographic Usage Mask", INTEGER, 0)?;
    w.end();
    w.begin(SECRET_DATA);
    w.enumeration(SECRET_DATA_TYPE, 2); // Seed
    w.begin(KEY_BLOCK);
    w.enumeration(KEY_FORMAT_TYPE, 2); // Opaque
    w.begin(KEY_VALUE);
    w.bytes(KEY_MATERIAL, BYTES, secret)?;
    Ok(w.finish())
}

/// Creates an AES-256 key for encrypting and decrypting.
fn create() -> Result<Vec<u8>> {
    let mut w = Writer::request(Operation::Create, 2);
    w.enumeration(OBJECT_TYPE, 2); // Symmetric Key
    w.begin(TEMPLATE_ATTRIBUTE);
    w.attribute("Cryptographic Algorithm", ENUMERATION, 3)?; // AES
    w.attribute("Cryptographic Length", INTEGER, 256)?;
    w.attribute("Cryptographic Usage Mask", INTEGER, 4 | 8)?; // Encrypt, Decrypt
    Ok(w.finish())
}

/// An operation on one object: Activate or Get.
fn on(op: Operation, id: &str) -> Result<Vec<u8>> {
    let mut w = Writer::request(op, 0);
    w.text(UNIQUE_IDENTIFIER, id)?;
    Ok(w.finish())
}

/// Encrypts (`iv` empty, the server picking it) or decrypts with AES-CBC.
fn crypt(id: &str, data: &[u8], iv: Option<&[u8]>) -> Result<Vec<u8>> {
    let mut w = Writer::request(if iv.is_some() { Operation::Decrypt } else { Operation::Encrypt }, 2);
    w.text(UNIQUE_IDENTIFIER, id)?;
    w.begin(CRYPTOGRAPHIC_PARAMETERS);
    w.enumeration(BLOCK_CIPHER_MODE, 1); // CBC
    w.enumeration(PADDING_METHOD, 3); // PKCS5
    w.enumeration(CRYPTOGRAPHIC_ALGORITHM, 3); // AES
    if iv.is_none() {
        w.boolean(RANDOM_IV, true);
    }
    w.end();
    w.bytes(DATA, BYTES, data)?;
    if let Some(iv) = iv {
        w.bytes(IV_COUNTER_NONCE, BYTES, iv)?;
    }
    Ok(w.finish())
}

// ---- TTLV reading ---------------------------------------------------------------

/// One item: its tag, type and value.
#[derive(Clone, Copy, Debug)]
struct Item<'a> {
    tag: u32,
    typ: u8,
    value: &'a [u8],
}

/// The item at the start of `b`, and what follows it (padding skipped).
fn item(b: &[u8]) -> Result<(Item<'_>, &[u8])> {
    let bad = || Error::Protocol("a KMIP item cut short");
    let h: [u8; 8] = b.get(..8).and_then(|h| h.try_into().ok()).ok_or_else(bad)?;
    let [t0, t1, t2, typ, l0, l1, l2, l3] = h;
    let tag = u32::from_be_bytes([0, t0, t1, t2]);
    let len = u32::from_be_bytes([l0, l1, l2, l3]) as usize;
    let value = b.get(8..).and_then(|v| v.get(..len)).ok_or_else(bad)?;
    // Structures are not padded; they are multiples of 8 already.
    let padded = if typ == STRUCTURE { len } else { len.div_ceil(8) * 8 };
    let rest = b.get(8..).and_then(|r| r.get(padded..)).unwrap_or_default();
    Ok((Item { tag, typ, value }, rest))
}

/// The first item tagged `tag` among the items of a structure's value.
fn child(mut b: &[u8], tag: u32) -> Result<Option<Item<'_>>> {
    while !b.is_empty() {
        let (it, rest) = item(b)?;
        if it.tag == tag {
            return Ok(Some(it));
        }
        b = rest;
    }
    Ok(None)
}

fn need<'a>(b: &'a [u8], tag: u32, typ: u8, what: &'static str) -> Result<&'a [u8]> {
    match child(b, tag)? {
        Some(it) if it.typ == typ => Ok(it.value),
        _ => Err(Error::Protocol(what)),
    }
}

fn enum_value(v: &[u8]) -> Option<u32> {
    v.get(..4).and_then(|v| v.try_into().ok()).map(u32::from_be_bytes)
}

/// The payload of a response, or the error the server answered with.
fn payload(msg: &[u8]) -> Result<&[u8]> {
    let (m, _) = item(msg)?;
    if m.tag != RESPONSE_MESSAGE || m.typ != STRUCTURE {
        return Err(Error::Protocol("a KMIP response that is not a response message"));
    }
    let batch = need(m.value, BATCH_ITEM, STRUCTURE, "a KMIP response without a batch item")?;
    let status = enum_value(need(batch, RESULT_STATUS, ENUMERATION, "a KMIP response without a result status")?);
    if status != Some(0) {
        let reason = child(batch, RESULT_REASON)?.and_then(|r| enum_value(r.value)).unwrap_or(0);
        let msg = match child(batch, RESULT_MESSAGE)? {
            Some(it) if it.typ == TEXT => String::from_utf8_lossy(it.value).chars().take(300).collect(),
            _ => String::new(),
        };
        let mut m = format!("kmip answered status {}, reason {reason:#x}", status.unwrap_or(u32::MAX));
        if !msg.is_empty() {
            m.push_str(": ");
            m.push_str(&msg);
        }
        return Err(Error::Kms(m.into()));
    }
    need(batch, RESPONSE_PAYLOAD, STRUCTURE, "a KMIP response without a payload")
}

fn unique_id(p: &[u8]) -> Result<String> {
    let id = need(p, UNIQUE_IDENTIFIER, TEXT, "a KMIP response without a unique identifier")?;
    std::str::from_utf8(id).map(str::to_owned).map_err(|_| Error::Protocol("a KMIP identifier that is not UTF-8"))
}

/// The key material of a Get response's secret data or symmetric key.
fn key_material(p: &[u8]) -> Result<&[u8]> {
    let obj = match child(p, SECRET_DATA)? {
        Some(it) if it.typ == STRUCTURE => it.value,
        _ => need(p, SYMMETRIC_KEY, STRUCTURE, "a KMIP Get response without secret data")?,
    };
    let block = need(obj, KEY_BLOCK, STRUCTURE, "KMIP secret data without a key block")?;
    let value = need(block, KEY_VALUE, STRUCTURE, "a KMIP key block without a key value")?;
    need(value, KEY_MATERIAL, BYTES, "a KMIP key value without its material")
}

// ---- the provider ---------------------------------------------------------------

/// Where a key's server is: its own endpoint, or the provider's.
fn endpoint(kms: &KmsProviders, own: Option<&str>) -> Result<Endpoint> {
    let e = own.or(kms.kmip_endpoint()).ok_or(Error::Config("a data key of the kmip provider, which is not set"))?;
    if e.starts_with("http://") {
        return Err(Error::Config("a KMIP endpoint is spoken to over TLS, not http://"));
    }
    let e = e.strip_prefix("https://").unwrap_or(e);
    let ep = Endpoint::parse(e)?;
    // Without a port, KMIP's, not HTTPS's.
    let bare = e.strip_suffix('/').unwrap_or(e);
    let has_port = bare.rsplit_once(':').is_some_and(|(h, p)| {
        !p.is_empty() && p.bytes().all(|c| c.is_ascii_digit()) && (!h.contains(':') || h.ends_with(']'))
    });
    Ok(if has_port { ep } else { ep.with_port(PORT) })
}

/// Sends one request and reads its response's payload into `resp`.
async fn call<S: Connect>(kms: &KmsProviders, ep: &Endpoint, msg: &mut [u8], resp: &mut Vec<u8>) -> Result<()> {
    let timeout = kms.timeout_or_default();
    let deadline = Instant::now() + timeout;
    let host = ep.host().trim_start_matches('[').trim_end_matches(']');
    let left = || deadline.saturating_duration_since(Instant::now()).max(std::time::Duration::from_millis(1));
    let mut sock = S::connect_tcp(host, ep.port(), Some(timeout)).await.map_err(Error::Io)?;
    // The handshake is bounded too.
    sock.set_timeout(Some(left())).map_err(Error::Io)?;
    let mut sock = kms.kmip_tls::<S>(sock, host).await?;
    sock.set_timeout(Some(left())).map_err(Error::Io)?;
    let r = transport::write_all(&mut sock, msg).await;
    // A Register request holds the secret.
    msg.fill(0);
    r.map_err(Error::Io)?;
    resp.clear();
    let mut chunk = [0u8; 4096];
    let mut want = 8;
    while resp.len() < want {
        if Instant::now() >= deadline {
            sock.shutdown();
            return Err(Error::Io(std::io::ErrorKind::TimedOut.into()));
        }
        sock.set_timeout(Some(left())).map_err(Error::Io)?;
        let n = transport::read(&mut sock, &mut chunk).await.map_err(Error::Io)?;
        if n == 0 {
            sock.shutdown();
            return Err(Error::Protocol("a KMIP response cut short"));
        }
        resp.extend_from_slice(chunk.get(..n).unwrap_or_default());
        if let Some(l) = resp.get(4..8).and_then(|l| <[u8; 4]>::try_from(l).ok()) {
            let len = u32::from_be_bytes(l) as usize;
            if len > MAX_RESPONSE {
                sock.shutdown();
                return Err(Error::Protocol("a KMIP response over 1 MiB"));
            }
            want = 8 + len;
        }
    }
    sock.shutdown();
    resp.truncate(want);
    Ok(())
}

/// Wraps `material`: with the server's secret, or, delegated, by the
/// server. Appends the result to `out`; returns the key id made, if the
/// master key had none.
pub(crate) async fn wrap<S: Connect>(
    kms: &KmsProviders,
    master: &MasterKey,
    material: &[u8],
    out: &mut Vec<u8>,
    seal: impl FnOnce(&[u8], &[u8], &mut Vec<u8>) -> Result<()>,
) -> Result<Option<String>> {
    let MasterKey::Kmip { key_id, endpoint: own, delegated } = master else {
        return Err(Error::Usage("not a kmip master key"));
    };
    let ep = endpoint(kms, own.as_deref())?;
    let mut resp = Vec::new();
    let mut made = None;
    let id = match key_id {
        Some(id) => id.clone(),
        None => {
            let mut secret = [0u8; 96];
            let mut msg = if *delegated {
                create()?
            } else {
                getrandom::getrandom(&mut secret).map_err(|_| Error::Bson("no random numbers for a KMIP secret"))?;
                register(&secret)?
            };
            secret.fill(0);
            call::<S>(kms, &ep, &mut msg, &mut resp).await?;
            let id = unique_id(payload(&resp)?)?;
            call::<S>(kms, &ep, &mut on(Operation::Activate, &id)?, &mut resp).await?;
            payload(&resp)?;
            made = Some(id.clone());
            id
        }
    };
    if *delegated {
        call::<S>(kms, &ep, &mut crypt(&id, material, None)?, &mut resp).await?;
        let p = payload(&resp)?;
        let iv = need(p, IV_COUNTER_NONCE, BYTES, "a KMIP Encrypt response without its IV")?;
        if iv.len() != 16 {
            return Err(Error::Protocol("a KMIP Encrypt response whose IV is not 16 bytes"));
        }
        out.extend_from_slice(iv);
        out.extend_from_slice(need(p, DATA, BYTES, "a KMIP Encrypt response without its data")?);
    } else {
        call::<S>(kms, &ep, &mut on(Operation::Get, &id)?, &mut resp).await?;
        let r = key_material(payload(&resp)?).and_then(|secret| seal(secret, material, out));
        resp.fill(0);
        r?;
    }
    Ok(made)
}

/// Unwraps `wrapped` into `out`.
pub(crate) async fn unwrap<S: Connect>(
    kms: &KmsProviders,
    master: &MasterKey,
    wrapped: &[u8],
    out: &mut Vec<u8>,
    open: impl FnOnce(&[u8], &[u8], &mut Vec<u8>) -> Result<()>,
) -> Result<()> {
    let MasterKey::Kmip { key_id: Some(id), endpoint: own, delegated } = master else {
        return Err(Error::Bson("a kmip data key without the id of its master key"));
    };
    let ep = endpoint(kms, own.as_deref())?;
    let mut resp = Vec::new();
    if *delegated {
        let (iv, data) = (wrapped.get(..16), wrapped.get(16..));
        let (Some(iv), Some(data)) = (iv, data) else {
            return Err(Error::Bson("a kmip data key cut short"));
        };
        call::<S>(kms, &ep, &mut crypt(id, data, Some(iv))?, &mut resp).await?;
        let r = need(payload(&resp)?, DATA, BYTES, "a KMIP Decrypt response without its data")
            .map(|d| out.extend_from_slice(d));
        resp.fill(0);
        r
    } else {
        call::<S>(kms, &ep, &mut on(Operation::Get, id)?, &mut resp).await?;
        let r = key_material(payload(&resp)?).and_then(|secret| open(secret, wrapped, out));
        resp.fill(0);
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn writes_ttlv() {
        // An Activate request, as kms-message writes it.
        let a = on(Operation::Activate, "1").unwrap();
        assert_eq!(
            hex(&a),
            "42007801000000704200770100000038420069010000002042006a0200000004000000010000000042006b02000000040000000000000000\
42000d0200000004000000010000000042000f010000002842005c05000000040000001200000000420079010000001042009407000000013100000000000000"
        );
        let (m, rest) = item(&a).unwrap();
        assert!(rest.is_empty() && m.tag == REQUEST_MESSAGE);
        let r = register(&[7; 96]).unwrap();
        assert_eq!(r.len() % 8, 0);
        assert_eq!(item(&r).unwrap().0.value.len() + 8, r.len());
        let e = crypt("abc", &[1; 96], None).unwrap();
        let (m, _) = item(&e).unwrap();
        let b = need(m.value, BATCH_ITEM, STRUCTURE, "").unwrap();
        let p = need(b, REQUEST_PAYLOAD, STRUCTURE, "").unwrap();
        assert_eq!(need(p, DATA, BYTES, "").unwrap(), &[1; 96]);
        assert!(child(p, IV_COUNTER_NONCE).unwrap().is_none());
    }

    /// A response message of one batch item.
    fn response(status: u32, payload: impl FnOnce(&mut Writer)) -> Vec<u8> {
        let mut w = Writer::new();
        w.begin(RESPONSE_MESSAGE);
        w.begin(BATCH_ITEM);
        w.enumeration(OPERATION, 10);
        w.enumeration(RESULT_STATUS, status);
        if status != 0 {
            w.enumeration(RESULT_REASON, 1);
            w.text(RESULT_MESSAGE, "no such object").unwrap();
        }
        w.begin(RESPONSE_PAYLOAD);
        payload(&mut w);
        w.finish()
    }

    #[test]
    fn reads_responses() {
        let r = response(0, |w| {
            w.text(UNIQUE_IDENTIFIER, "42").unwrap();
            w.begin(SECRET_DATA);
            w.enumeration(SECRET_DATA_TYPE, 2);
            w.begin(KEY_BLOCK);
            w.enumeration(KEY_FORMAT_TYPE, 2);
            w.begin(KEY_VALUE);
            w.bytes(KEY_MATERIAL, BYTES, &[9; 96]).unwrap();
        });
        let p = payload(&r).unwrap();
        assert_eq!(unique_id(p).unwrap(), "42");
        assert_eq!(key_material(p).unwrap(), &[9; 96]);
        let e = payload(&response(1, |_| {})).unwrap_err().to_string();
        assert!(e.contains("status 1") && e.contains("no such object"), "{e}");
    }

    #[test]
    fn broken_responses_are_errors() {
        let good = response(0, |w| w.text(UNIQUE_IDENTIFIER, "42").unwrap());
        let mut seed = 0x9e37_79b9_u32;
        let mut rnd = || {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed
        };
        for n in 0..good.len() {
            let _ = payload(good.get(..n).unwrap()).and_then(unique_id);
        }
        for _ in 0..20_000 {
            let mut b = good.clone();
            for _ in 0..1 + rnd() % 4 {
                let i = rnd() as usize % b.len();
                b[i] = rnd() as u8;
            }
            let _ = payload(&b).and_then(|p| unique_id(p).and(key_material(p).map(|_| String::new())));
        }
    }
}
