//! Automatic client-side field level encryption: commands rewritten by
//! `mongocryptd` from a collection's JSON schema, the fields it marks
//! encrypted by the client before the command is sent, and every
//! encrypted value in the reply decrypted.
//!
//! `mongocryptd` (shipped with MongoDB Enterprise and Atlas) reads a
//! command and the collection's `$jsonSchema` and answers the same command
//! with each value to encrypt replaced by a marking: binary subtype 6,
//! first byte 0, then a document of the algorithm (`a`), the data key
//! (`ki` by UUID or `ka` by alternate name) and the value (`v`). The
//! marking becomes the value encrypted with that key, so the server
//! stores and matches ciphertext only.
//!
//! ```no_run
//! # use dbio_mongo::{Conn, doc, auto::AutoEncryption, csfle::ClientEncryption};
//! # fn f(c: &mut Conn, cryptd: &mut Conn, master: [u8; 96]) -> dbio_mongo::Result<()> {
//! let ce = ClientEncryption::new("encryption.__keyVault", master)?;
//! // The schema of hr.people; without one, the collection's own
//! // validator ($jsonSchema) is read from the server.
//! let mut ae = AutoEncryption::new(ce);
//! let schema = doc! { "bsonType": "object", "properties": { "ssn": { "encrypt": {
//!     "keyId": "/ssnKey", "bsonType": "string",
//!     "algorithm": "AEAD_AES_256_CBC_HMAC_SHA_512-Deterministic" } } } };
//! ae.schema("hr.people", &schema)?;
//! c.run_encrypted(&mut ae, cryptd, "hr", &doc! {
//!     "insert": "people", "documents": [ { "name": "Ann", "ssn": "123-45-6789", "ssnKey": "k1" } ] })?;
//! let reply = c.run_encrypted(&mut ae, cryptd, "hr", &doc! { "find": "people", "filter": { "ssn": "123-45-6789" } })?;
//! # Ok(()) }
//! ```

use crate::bson::{Binary, Bson, Doc, DocBuf, Document, ToBson, Writer};
use crate::conn::Core;
use crate::csfle::{Algorithm, ClientEncryption, Decrypted, ENCRYPTED_SUBTYPE, Encrypted, KeyId};
use crate::error::{Error, Result};
use dbio_core::connect::Connect;

/// How deep documents are walked; deeper ones are refused.
const MAX_DEPTH: u32 = 100;

/// The commands `mongocryptd` is asked about: those that read or write a
/// collection's fields.
const COMMANDS: &[&str] =
    &["aggregate", "count", "delete", "distinct", "find", "findAndModify", "findandmodify", "insert", "update"];

/// Automatic encryption: the [`ClientEncryption`] whose keys it uses, the
/// JSON schemas of the collections, and buffers kept from one command to
/// the next, so a warm command allocates nothing on the client.
pub struct AutoEncryption {
    ce: ClientEncryption,
    /// Namespace, schema (none: the collection has none), and whether it
    /// was read from the server.
    schemas: Vec<(String, Option<DocBuf>, bool)>,
    /// Alternate key names already looked up.
    alt_names: Vec<(String, KeyId)>,
    cmd: Vec<u8>,
    reply: Vec<u8>,
    out: Vec<u8>,
    enc: Encrypted,
    dec: Decrypted,
    missing: Vec<KeyId>,
    missing_alt: Vec<String>,
}

impl std::fmt::Debug for AutoEncryption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoEncryption").field("ce", &self.ce).field("schemas", &self.schemas.len()).finish()
    }
}

impl AutoEncryption {
    /// Automatic encryption with the keys of `ce`.
    pub fn new(ce: ClientEncryption) -> Self {
        AutoEncryption {
            ce,
            schemas: Vec::new(),
            alt_names: Vec::new(),
            cmd: Vec::new(),
            reply: Vec::new(),
            out: Vec::new(),
            enc: Encrypted::new(),
            dec: Decrypted::new(),
            missing: Vec::new(),
            missing_alt: Vec::new(),
        }
    }

    /// The JSON schema of `namespace` (`db.collection`): the fields it
    /// marks with `encrypt` are encrypted. A schema given here is trusted
    /// over the server's, which could be changed to leave fields in the
    /// clear.
    pub fn schema<D: Document + ?Sized>(&mut self, namespace: &str, json_schema: &D) -> Result<&mut Self> {
        if !namespace.contains('.') {
            return Err(Error::Config("a namespace such as db.collection"));
        }
        let s = DocBuf::from_doc(json_schema)?;
        self.schemas.retain(|(ns, _, _)| ns != namespace);
        self.schemas.push((namespace.to_owned(), Some(s), false));
        Ok(self)
    }

    /// Forgets the schemas read from the server, to read them again after
    /// a collection's validator changed.
    pub fn clear_remote_schemas(&mut self) {
        self.schemas.retain(|(_, _, remote)| !remote);
    }

    /// The [`ClientEncryption`] the keys come from, for explicit
    /// encryption alongside.
    pub fn client_encryption(&mut self) -> &mut ClientEncryption {
        &mut self.ce
    }

    fn find_schema(&self, db: &str, coll: &str) -> Option<usize> {
        self.schemas.iter().position(|(ns, _, _)| {
            ns.len() == db.len() + 1 + coll.len()
                && ns.starts_with(db)
                && ns.as_bytes().get(db.len()) == Some(&b'.')
                && ns.ends_with(coll)
        })
    }
}

/// The command for `mongocryptd`: the command, its schema, and where the
/// schema came from.
struct ForCryptd<'a> {
    cmd: Doc<'a>,
    schema: Doc<'a>,
    remote: bool,
}

impl Document for ForCryptd<'_> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        self.cmd.write_fields(w);
        w.document("jsonSchema", &self.schema);
        w.boolean("isRemoteSchema", self.remote);
    }
}

/// Calls `f` with the bytes of every binary of subtype 6 in `d`.
fn each_encrypted(d: Doc<'_>, depth: u32, f: &mut impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(Error::Bson("a document nested too deep to encrypt or decrypt"));
    }
    for e in d.iter() {
        match e?.1 {
            Bson::Binary(b) if b.subtype == ENCRYPTED_SUBTYPE => f(b.bytes)?,
            Bson::Document(d) => each_encrypted(d, depth + 1, f)?,
            Bson::Array(a) => each_encrypted(a.as_doc(), depth + 1, f)?,
            _ => {}
        }
    }
    Ok(())
}

/// Writes the fields of `d`, but `$db`, each binary of subtype 6 written
/// by `f`.
fn rewrite(
    d: Doc<'_>,
    w: &mut Writer<'_>,
    depth: u32,
    f: &mut impl FnMut(&str, &[u8], &mut Writer<'_>) -> Result<()>,
) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(Error::Bson("a document nested too deep to encrypt or decrypt"));
    }
    for e in d.iter() {
        let (k, v) = e?;
        match v {
            Bson::Binary(b) if b.subtype == ENCRYPTED_SUBTYPE => f(k, b.bytes, w)?,
            Bson::Document(d) => {
                if depth == 0 && k == "$db" {
                    continue;
                }
                let m = w.open_document(k);
                rewrite(d, w, depth + 1, f)?;
                w.close(m);
            }
            Bson::Array(a) => {
                let m = w.open_array(k);
                rewrite(a.as_doc(), w, depth + 1, f)?;
                w.close(m);
            }
            _ if depth == 0 && k == "$db" => {}
            v => v.write_bson(k, w),
        }
    }
    Ok(())
}

/// A marking's fields: algorithm, key (UUID or alternate name), value.
struct Marking<'a> {
    algorithm: Algorithm,
    id: Option<KeyId>,
    alt: Option<&'a str>,
    value: Bson<'a>,
}

fn marking(bytes: &[u8]) -> Result<Marking<'_>> {
    let d = Doc::from_bytes(bytes.get(1..).unwrap_or_default())?;
    let algorithm = match d.get::<i32>("a")? {
        1 => Algorithm::Deterministic,
        2 => Algorithm::Random,
        _ => return Err(Error::Unsupported("a marking of an algorithm other than FLE 1 (queryable encryption)")),
    };
    let id = match d.get::<Option<Binary<'_>>>("ki")? {
        Some(b) => Some(b.bytes.try_into().map_err(|_| Error::Bson("a marking whose key is not a UUID"))?),
        None => None,
    };
    let alt = d.get::<Option<&str>>("ka")?;
    if id.is_none() && alt.is_none() {
        return Err(Error::Bson("a marking without its key"));
    }
    let value = d.value("v")?.ok_or(Error::Bson("a marking without its value"))?;
    Ok(Marking { algorithm, id, alt, value })
}

impl<S: Connect> Core<S> {
    /// Runs `cmd` with its fields encrypted as the collection's schema
    /// says (asking `cryptd`), and returns the reply with every encrypted
    /// value decrypted.
    pub(crate) async fn run_encrypted<'a, D: Document + ?Sized>(
        &mut self,
        ae: &'a mut AutoEncryption,
        cryptd: &mut Core<S>,
        db: &str,
        cmd: &D,
    ) -> Result<Doc<'a>> {
        ae.cmd.clear();
        let mut w = Writer::new(&mut ae.cmd);
        let at = w.begin();
        cmd.write_fields(&mut w);
        w.end(at);
        w.result()?;
        let marked = self.mark(ae, cryptd, db).await?;
        let send = if marked { &ae.out } else { &ae.cmd };
        let reply = self.run_command(db, &Doc::from_bytes(send)?).await?;
        ae.reply.clear();
        ae.reply.extend_from_slice(reply.as_bytes());
        self.decrypt_reply(ae).await?;
        Doc::from_bytes(&ae.out)
    }

    /// Asks `cryptd` to mark the command in `ae.cmd` and encrypts what it
    /// marks into `ae.out`: false if nothing is to be encrypted.
    async fn mark(&mut self, ae: &mut AutoEncryption, cryptd: &mut Core<S>, db: &str) -> Result<bool> {
        let cmd = Doc::from_bytes(&ae.cmd)?;
        let Some((name, Bson::String(coll))) = cmd.iter().next().transpose()? else {
            return Ok(false);
        };
        if !COMMANDS.contains(&name) {
            return Ok(false);
        }
        let i = match ae.find_schema(db, coll) {
            Some(i) => i,
            None => {
                let s = self.remote_schema(db, coll).await?;
                ae.schemas.push((format!("{db}.{coll}"), s, true));
                ae.schemas.len() - 1
            }
        };
        let Some((_, Some(schema), remote)) = ae.schemas.get(i) else {
            return Ok(false);
        };
        let q = ForCryptd { cmd, schema: schema.as_doc(), remote: *remote };
        let r = cryptd.run_command(db, &q).await?;
        if !r.get::<Option<bool>>("hasEncryptionPlaceholders")?.unwrap_or(false) {
            return Ok(false);
        }
        let result: Doc<'_> = r.get("result")?;
        // The keys the markings name, fetched before the rewrite.
        ae.missing.clear();
        ae.missing_alt.clear();
        {
            let (ce, alt_names, missing, missing_alt) = (&ae.ce, &ae.alt_names, &mut ae.missing, &mut ae.missing_alt);
            each_encrypted(result, 0, &mut |b| {
                if b.first() != Some(&0) {
                    return Ok(());
                }
                let m = marking(b)?;
                if let Some(id) = m.id {
                    if !ce.has_key(&id) && !missing.contains(&id) {
                        missing.push(id);
                    }
                } else if let Some(a) = m.alt {
                    if !alt_names.iter().any(|(n, _)| n == a) && !missing_alt.iter().any(|n| n == a) {
                        missing_alt.push(a.to_owned());
                    }
                }
                Ok(())
            })?;
        }
        while let Some(n) = ae.missing_alt.pop() {
            let id = self
                .data_key_id(&mut ae.ce, &n)
                .await?
                .ok_or(Error::Config("no data key with that alternate name in the key vault"))?;
            ae.alt_names.push((n, id));
        }
        while let Some(id) = ae.missing.pop() {
            self.load_key(&mut ae.ce, id).await?;
        }
        ae.out.clear();
        let (ce, alt_names, enc) = (&mut ae.ce, &ae.alt_names, &mut ae.enc);
        let mut w = Writer::new(&mut ae.out);
        let at = w.begin();
        rewrite(result, &mut w, 0, &mut |k, b, w| {
            if b.first() != Some(&0) {
                // Encrypted already: kept as it is.
                w.binary(k, ENCRYPTED_SUBTYPE, b);
                return Ok(());
            }
            let m = marking(b)?;
            let id = match (m.id, m.alt) {
                (Some(id), _) => id,
                (None, Some(a)) => alt_names
                    .iter()
                    .find(|(n, _)| n == a)
                    .map(|(_, id)| *id)
                    .ok_or(Error::Config("a data key not found"))?,
                (None, None) => return Err(Error::Bson("a marking without its key")),
            };
            ce.encrypt_cached(id, &m.value, m.algorithm, enc)?;
            w.binary(k, ENCRYPTED_SUBTYPE, enc.as_bytes());
            Ok(())
        })?;
        w.end(at);
        w.result()?;
        Ok(true)
    }

    /// The `$jsonSchema` of the collection's validator, if it has one.
    async fn remote_schema(&mut self, db: &str, coll: &str) -> Result<Option<DocBuf>> {
        let r = self.run_command(db, &crate::doc! { "listCollections": 1i32, "filter": { "name": coll } }).await?;
        let cursor: Doc<'_> = r.get("cursor")?;
        let batch: crate::bson::Array<'_> = cursor.get("firstBatch")?;
        let Some(first) = batch.docs().next().transpose()? else {
            return Ok(None);
        };
        let schema = first
            .get::<Option<Doc<'_>>>("options")?
            .map(|o| o.get::<Option<Doc<'_>>>("validator"))
            .transpose()?
            .flatten()
            .map(|v| v.get::<Option<Doc<'_>>>("$jsonSchema"))
            .transpose()?
            .flatten();
        Ok(schema.map(|s| s.to_doc_buf()))
    }

    /// Decrypts every encrypted value of the reply in `ae.reply` into
    /// `ae.out`.
    async fn decrypt_reply(&mut self, ae: &mut AutoEncryption) -> Result<()> {
        let reply = Doc::from_bytes(&ae.reply)?;
        ae.missing.clear();
        {
            let (ce, missing) = (&ae.ce, &mut ae.missing);
            each_encrypted(reply, 0, &mut |b| {
                if let Some(id) = b.get(1..17).and_then(|k| KeyId::try_from(k).ok()) {
                    if matches!(b.first(), Some(1 | 2)) && !ce.has_key(&id) && !missing.contains(&id) {
                        missing.push(id);
                    }
                }
                Ok(())
            })?;
        }
        while let Some(id) = ae.missing.pop() {
            self.load_key(&mut ae.ce, id).await?;
        }
        ae.out.clear();
        let (ce, dec) = (&mut ae.ce, &mut ae.dec);
        let mut w = Writer::new(&mut ae.out);
        let at = w.begin();
        rewrite(reply, &mut w, 0, &mut |k, b, w| {
            if !matches!(b.first(), Some(1 | 2)) {
                w.binary(k, ENCRYPTED_SUBTYPE, b);
                return Ok(());
            }
            ce.decrypt_cached(b, dec)?;
            dec.value()?.write_bson(k, w);
            Ok(())
        })?;
        w.end(at);
        w.result()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doc;

    #[test]
    fn walks_rewrites_and_refuses_deep_documents() {
        let d = DocBuf::from_doc(&doc! {
            "$db": "x",
            "a": Binary { subtype: 6, bytes: &[9, 1] },
            "b": [ { "c": Binary { subtype: 6, bytes: &[9, 2] } }, 3i32 ],
            "e": { "$db": "kept" },
        })
        .unwrap();
        let mut seen = Vec::new();
        each_encrypted(d.as_doc(), 0, &mut |b| {
            seen.push(b.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, [vec![9, 1], vec![9, 2]]);
        let mut out = Vec::new();
        let mut w = Writer::new(&mut out);
        let at = w.begin();
        rewrite(d.as_doc(), &mut w, 0, &mut |k, b, w| {
            w.int32(k, b.get(1).copied().unwrap_or(0).into());
            Ok(())
        })
        .unwrap();
        w.end(at);
        let r = Doc::from_bytes(&out).unwrap();
        assert!(!r.contains("$db").unwrap());
        assert_eq!(r.get::<i32>("a").unwrap(), 1);
        let e: Doc<'_> = r.get("e").unwrap();
        assert_eq!(e.get::<&str>("$db").unwrap(), "kept");
        assert_eq!(r.get::<crate::bson::Array<'_>>("b").unwrap().len(), 2);

        // 150 levels deep.
        let mut deep = vec![0u8; 0];
        for _ in 0..150 {
            deep.extend_from_slice(&[0, 0, 0, 0, 3, b'a', 0]);
        }
        deep.extend_from_slice(&[5, 0, 0, 0, 0]);
        deep.extend(std::iter::repeat_n(0u8, 150));
        let n = deep.len();
        for i in 0..150 {
            let len = (n - i * 7 - i) as u32;
            deep[i * 7..i * 7 + 4].copy_from_slice(&len.to_le_bytes());
        }
        let d = Doc::from_bytes(&deep).unwrap();
        let e = each_encrypted(d, 0, &mut |_| Ok(())).unwrap_err();
        assert!(e.to_string().contains("too deep"), "{e}");
    }

    #[test]
    fn markings() {
        let id = [7u8; 16];
        let mut b = vec![0u8];
        b.extend_from_slice(
            DocBuf::from_doc(&doc! { "a": 1i32, "ki": Binary { subtype: 4, bytes: &id }, "v": "x" })
                .unwrap()
                .as_bytes(),
        );
        let m = marking(&b).unwrap();
        assert_eq!(m.algorithm, Algorithm::Deterministic);
        assert_eq!(m.id, Some(id));
        assert_eq!(m.value, Bson::String("x"));
        let mut b = vec![0u8];
        b.extend_from_slice(DocBuf::from_doc(&doc! { "a": 2i32, "ka": "k", "v": 1i32 }).unwrap().as_bytes());
        let m = marking(&b).unwrap();
        assert_eq!((m.algorithm, m.alt), (Algorithm::Random, Some("k")));
        for bad in [
            DocBuf::from_doc(&doc! { "a": 3i32, "ka": "k", "v": 1i32 }).unwrap(),
            DocBuf::from_doc(&doc! { "a": 1i32, "v": 1i32 }).unwrap(),
            DocBuf::from_doc(&doc! { "a": 1i32, "ka": "k" }).unwrap(),
        ] {
            let mut b = vec![0u8];
            b.extend_from_slice(bad.as_bytes());
            assert!(marking(&b).is_err());
        }
        assert!(marking(&[0]).is_err());
        assert!(marking(&[]).is_err());
    }
}
