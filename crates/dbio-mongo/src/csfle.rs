//! Client-side field level encryption (CSFLE), explicit: values encrypted
//! by the client before they are sent and decrypted after they are read,
//! with data keys kept in a key vault collection, each wrapped by a master
//! key the server never sees.
//!
//! The cipher is MongoDB's `AEAD_AES_256_CBC_HMAC_SHA_512`, as
//! libmongocrypt writes it, so values encrypted here are read by every
//! MongoDB driver and the other way round: BSON binary subtype 6, its
//! first byte 1 (deterministic) or 2 (random), the data key's UUID, the
//! value's BSON type, then IV, AES-256-CBC ciphertext and a 32-byte
//! HMAC-SHA-512 tag. Data keys are 96 bytes (MAC, encryption and IV keys)
//! and the `local` KMS provider wraps them with a 96-byte master key the
//! same way.
//!
//! ```no_run
//! # use dbio_mongo::{Conn, doc, csfle::{Algorithm, ClientEncryption}};
//! # fn f(c: &mut Conn, master: [u8; 96]) -> dbio_mongo::Result<()> {
//! let mut ce = ClientEncryption::new("encryption.__keyVault", master)?;
//! let key = c.create_data_key(&mut ce, &["ssn-key"])?;
//! let ssn = c.encrypt(&mut ce, "123-45-6789", Algorithm::Deterministic, key)?;
//! c.collection("hr", "people").insert_one(&doc! { "name": "Ann", "ssn": &ssn })?;
//! // A deterministic value can be looked up by its ciphertext.
//! let found = c.collection("hr", "people").find_one(&doc! { "ssn": &ssn })?;
//! # Ok(()) }
//! ```

use crate::bson::Document;
use crate::bson::{Binary, Bson, DateTime, Doc, DocBuf, FromBson, ToBson, Writer};
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::kms::Op;
pub use crate::kms::{KmsProviders, MasterKey};
use crate::options::FindOptions;
use aes::cipher::generic_array::GenericArray;
use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit as _};
use dbio_core::connect::Connect;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha512;
use std::sync::Arc;

type HmacSha512 = Hmac<Sha512>;

/// The BSON binary subtype of an encrypted value.
pub const ENCRYPTED_SUBTYPE: u8 = 6;
const KEY_LEN: usize = 96;
const BLOCK: usize = 16;
const TAG: usize = 32;
/// Data keys kept unwrapped, most recent last.
const MAX_KEYS: usize = 256;

/// How a value is encrypted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Algorithm {
    /// `AEAD_AES_256_CBC_HMAC_SHA_512-Deterministic`: the same value under
    /// the same key gives the same ciphertext, so it can be matched in a
    /// filter. Not for values with few possible values (booleans), nor
    /// for doubles, decimals, documents and arrays.
    Deterministic,
    /// `AEAD_AES_256_CBC_HMAC_SHA_512-Random`: a fresh IV each time.
    Random,
}

/// A data key's UUID.
pub type KeyId = [u8; 16];

/// A data key, unwrapped: MAC, encryption and IV keys.
struct DataKey {
    mac: [u8; 32],
    enc: aes::Aes256,
    iv: [u8; 32],
}

impl DataKey {
    fn new(material: &[u8]) -> Result<Self> {
        if material.len() != KEY_LEN {
            return Err(Error::Bson("a data key that is not 96 bytes"));
        }
        let mut mac = [0u8; 32];
        let mut enc = [0u8; 32];
        let mut iv = [0u8; 32];
        mac.copy_from_slice(material.get(..32).unwrap_or(&[0; 32]));
        enc.copy_from_slice(material.get(32..64).unwrap_or(&[0; 32]));
        iv.copy_from_slice(material.get(64..96).unwrap_or(&[0; 32]));
        let enc = aes::Aes256::new_from_slice(&enc).map_err(|_| Error::Bson("AES refused the key"))?;
        Ok(DataKey { mac, enc, iv })
    }
}

fn hmac(key: &[u8]) -> Result<HmacSha512> {
    <HmacSha512 as KeyInit>::new_from_slice(key).map_err(|_| Error::Bson("HMAC refused the key"))
}

/// The tag over `aad`, the IV and ciphertext, and `aad`'s length in bits.
fn tag(key: &DataKey, aad: &[u8], iv_ct: &[u8]) -> Result<[u8; TAG]> {
    let mut m = hmac(&key.mac)?;
    m.update(aad);
    m.update(iv_ct);
    m.update(&(8 * aad.len() as u64).to_be_bytes());
    let full = m.finalize().into_bytes();
    let mut t = [0u8; TAG];
    t.copy_from_slice(full.get(..TAG).unwrap_or(&[0; TAG]));
    Ok(t)
}

/// Encrypts `plain` with `aad`, appending IV, ciphertext and tag to `out`.
fn seal(key: &DataKey, deterministic: bool, aad: &[u8], plain: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut iv = [0u8; BLOCK];
    if deterministic {
        let mut m = hmac(&key.iv)?;
        m.update(aad);
        m.update(&(8 * aad.len() as u64).to_be_bytes());
        m.update(plain);
        iv.copy_from_slice(m.finalize().into_bytes().get(..BLOCK).unwrap_or(&[0; BLOCK]));
    } else {
        getrandom::getrandom(&mut iv).map_err(|_| Error::Bson("no random numbers for an IV"))?;
    }
    let at = out.len();
    out.extend_from_slice(&iv);
    let mut prev = iv;
    let pad = BLOCK - plain.len() % BLOCK;
    for i in 0..plain.len() / BLOCK + 1 {
        let mut block = [pad as u8; BLOCK];
        let src = plain.get(i * BLOCK..).unwrap_or_default();
        let take = src.len().min(BLOCK);
        block.get_mut(..take).unwrap_or_default().copy_from_slice(src.get(..take).unwrap_or_default());
        for (b, p) in block.iter_mut().zip(prev) {
            *b ^= p;
        }
        key.enc.encrypt_block(GenericArray::from_mut_slice(&mut block));
        out.extend_from_slice(&block);
        prev = block;
    }
    let t = tag(key, aad, out.get(at..).unwrap_or_default())?;
    out.extend_from_slice(&t);
    Ok(())
}

/// Decrypts IV, ciphertext and tag in `data`, appending the plaintext to
/// `out`; the tag is checked first, in constant time.
fn open(key: &DataKey, aad: &[u8], data: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let bad = || Error::Bson("a value that does not decrypt: a wrong key, or tampered with");
    if data.len() < BLOCK + BLOCK + TAG || !(data.len() - TAG).is_multiple_of(BLOCK) {
        return Err(bad());
    }
    let (iv_ct, want) = data.split_at(data.len() - TAG);
    let got = tag(key, aad, iv_ct)?;
    if want.iter().zip(got.iter()).fold(0u8, |a, (x, y)| a | (x ^ y)) != 0 {
        return Err(bad());
    }
    let (iv, ct) = iv_ct.split_at(BLOCK);
    let mut prev = [0u8; BLOCK];
    prev.copy_from_slice(iv);
    let at = out.len();
    for c in ct.chunks_exact(BLOCK) {
        let mut block = [0u8; BLOCK];
        block.copy_from_slice(c);
        key.enc.decrypt_block(GenericArray::from_mut_slice(&mut block));
        for (b, p) in block.iter_mut().zip(prev) {
            *b ^= p;
        }
        prev.copy_from_slice(c);
        out.extend_from_slice(&block);
    }
    let pad = *out.last().ok_or_else(bad)? as usize;
    let n = out.len() - at;
    if pad == 0
        || pad > BLOCK
        || pad > n
        || out.get(out.len() - pad..).is_none_or(|p| p.iter().any(|&b| b as usize != pad))
    {
        out.truncate(at);
        return Err(bad());
    }
    out.truncate(out.len() - pad);
    Ok(())
}

/// A value encrypted on the client: BSON binary of subtype 6, written as
/// such wherever a value goes (a document, a filter).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Encrypted(Vec<u8>);

impl Encrypted {
    /// An empty value, to encrypt into with
    /// [`encrypt_into`](crate::Conn::encrypt_into) again and again
    /// without allocating.
    pub fn new() -> Self {
        Self::default()
    }

    /// The binary's bytes: blob subtype, key UUID, BSON type, ciphertext.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The binary value.
    pub fn binary(&self) -> Binary<'_> {
        Binary { subtype: ENCRYPTED_SUBTYPE, bytes: &self.0 }
    }

    /// The data key it was encrypted with.
    pub fn key_id(&self) -> Option<KeyId> {
        self.0.get(1..17).and_then(|k| k.try_into().ok())
    }
}

impl std::fmt::Debug for Encrypted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Encrypted({} bytes)", self.0.len())
    }
}

impl ToBson for Encrypted {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        self.binary().write_bson(key, w);
    }
}

/// A value decrypted: read it with [`value`](Decrypted::value).
#[derive(Clone, Default)]
pub struct Decrypted {
    /// A document of one field, `v`, the value.
    doc: Vec<u8>,
}

impl Decrypted {
    /// An empty value, to decrypt into with
    /// [`decrypt_into`](crate::Conn::decrypt_into) again and again
    /// without allocating.
    pub fn new() -> Self {
        Self::default()
    }

    /// The value.
    pub fn value(&self) -> Result<Bson<'_>> {
        Doc::from_bytes(&self.doc)?.value("v")?.ok_or(Error::Bson("a decrypted value that is missing"))
    }

    /// The value converted, such as to a `&str`, an `i64` or a [`Doc`]
    /// for an encrypted document.
    pub fn get<'a, T: FromBson<'a>>(&'a self) -> Result<T> {
        Doc::from_bytes(&self.doc)?.get("v")
    }
}

impl std::fmt::Debug for Decrypted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Decrypted(..)")
    }
}

/// Explicit encryption: the key vault, the master key that wraps its data
/// keys (the `local` KMS provider), and the data keys unwrapped so far.
pub struct ClientEncryption {
    pub(crate) vault_db: String,
    pub(crate) vault_coll: String,
    kms: KmsProviders,
    /// The `local` provider's master key, ready.
    local: Option<DataKey>,
    keys: Vec<(KeyId, Arc<DataKey>)>,
    scratch: Vec<u8>,
}

impl std::fmt::Debug for ClientEncryption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientEncryption")
            .field("key_vault", &format_args!("{}.{}", self.vault_db, self.vault_coll))
            .finish()
    }
}

impl ClientEncryption {
    /// Data keys in `key_vault` (`db.collection`, such as
    /// `encryption.__keyVault`), wrapped by the 96-byte `local` master key.
    /// Keep the master key out of the database: whoever has it reads every
    /// value.
    pub fn new(key_vault: &str, local_master_key: [u8; 96]) -> Result<Self> {
        Self::with_kms(key_vault, KmsProviders::new().local(local_master_key))
    }

    /// Data keys in `key_vault`, wrapped by the master keys of the
    /// providers in `kms`: [`local`](KmsProviders::local), AWS, Azure or
    /// GCP. A cloud provider is asked once per data key; the keys it
    /// unwraps are kept here.
    pub fn with_kms(key_vault: &str, kms: KmsProviders) -> Result<Self> {
        let Some((db, coll)) = key_vault.split_once('.').filter(|(d, c)| !d.is_empty() && !c.is_empty()) else {
            return Err(Error::Config("a key vault namespace such as encryption.__keyVault"));
        };
        let local = kms.local.as_ref().map(|k| DataKey::new(k)).transpose()?;
        Ok(ClientEncryption {
            vault_db: db.to_owned(),
            vault_coll: coll.to_owned(),
            kms,
            local,
            keys: Vec::new(),
            scratch: Vec::new(),
        })
    }

    fn local(&self) -> Result<&DataKey> {
        self.local.as_ref().ok_or(Error::Config("a data key of the local provider, which is not set"))
    }

    /// Wraps `material` with `master`, appending the result to `out`;
    /// returns the KMIP key id made for a master key that had none.
    async fn wrap<S: Connect>(
        &mut self,
        master: &MasterKey,
        material: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<Option<String>> {
        match master {
            MasterKey::Local => seal(self.local()?, false, &[], material, out).map(|()| None),
            MasterKey::Kmip { .. } => {
                let seal =
                    |secret: &[u8], m: &[u8], out: &mut Vec<u8>| seal(&DataKey::new(secret)?, false, &[], m, out);
                crate::kmip::wrap::<S>(&self.kms, master, material, out, seal).await
            }
            _ => self.kms.call::<S>(master, Op::Wrap, material, out).await.map(|()| None),
        }
    }

    /// Unwraps `wrapped` with `master` into `out`.
    async fn unwrap<S: Connect>(&mut self, master: &MasterKey, wrapped: &[u8], out: &mut Vec<u8>) -> Result<()> {
        match master {
            MasterKey::Local => open(self.local()?, &[], wrapped, out),
            MasterKey::Kmip { .. } => {
                let open = |secret: &[u8], w: &[u8], out: &mut Vec<u8>| open(&DataKey::new(secret)?, &[], w, out);
                crate::kmip::unwrap::<S>(&self.kms, master, wrapped, out, open).await
            }
            _ => self.kms.call::<S>(master, Op::Unwrap, wrapped, out).await,
        }
    }

    /// A new data key wrapped by `master`: its UUID, the key, and the key
    /// vault document to insert. The key is kept once the document is in
    /// the vault.
    async fn new_key_doc<S: Connect>(
        &mut self,
        master: &MasterKey,
        alt_names: &[&str],
    ) -> Result<(KeyId, DataKey, DocBuf)> {
        let mut material = [0u8; KEY_LEN];
        getrandom::getrandom(&mut material).map_err(|_| Error::Bson("no random numbers for a key"))?;
        let mut id = [0u8; 16];
        getrandom::getrandom(&mut id).map_err(|_| Error::Bson("no random numbers for a key id"))?;
        // A version 4 UUID.
        if let Some(b) = id.get_mut(6) {
            *b = (*b & 0x0f) | 0x40;
        }
        if let Some(b) = id.get_mut(8) {
            *b = (*b & 0x3f) | 0x80;
        }
        let mut wrapped = Vec::with_capacity(KEY_LEN + 2 * BLOCK + TAG);
        let r = match self.wrap::<S>(master, &material, &mut wrapped).await {
            Ok(made) => DataKey::new(&material).map(|k| (k, made)),
            Err(e) => Err(e),
        };
        material.fill(0);
        let (key, made) = r?;
        let filled;
        let master = match made {
            Some(id) => {
                filled = master.clone().key_id(&id);
                &filled
            }
            None => master,
        };
        let now = DateTime::now();
        let d = crate::doc! {
            "_id": Binary { subtype: 4, bytes: &id },
            "keyMaterial": Binary::new(&wrapped),
            "creationDate": now,
            "updateDate": now,
            "status": 0i32,
            "masterKey": MasterKeyDoc(master),
            "keyAltNames": alt_names,
        };
        Ok((id, key, DocBuf::from_doc(&d)?))
    }

    fn remember(&mut self, id: KeyId, key: DataKey) -> Arc<DataKey> {
        if self.keys.len() >= MAX_KEYS {
            self.keys.remove(0);
        }
        let k = Arc::new(key);
        self.keys.push((id, k.clone()));
        k
    }

    fn cached(&self, id: &KeyId) -> Option<Arc<DataKey>> {
        self.keys.iter().find(|(i, _)| i == id).map(|(_, k)| k.clone())
    }

    /// Whether data key `id` is unwrapped and kept.
    pub(crate) fn has_key(&self, id: &KeyId) -> bool {
        self.keys.iter().any(|(i, _)| i == id)
    }

    /// Encrypts with a data key already kept.
    #[cfg_attr(not(feature = "csfle"), allow(dead_code))]
    pub(crate) fn encrypt_cached<T: ToBson + ?Sized>(
        &mut self,
        id: KeyId,
        value: &T,
        algorithm: Algorithm,
        out: &mut Encrypted,
    ) -> Result<()> {
        let k = self
            .keys
            .iter()
            .find(|(i, _)| *i == id)
            .map(|(_, k)| k.clone())
            .ok_or(Error::Config("a data key not loaded"))?;
        self.seal_value((id, &k), value, algorithm, out)
    }

    /// Decrypts the payload of a subtype-6 binary with a data key already
    /// kept.
    pub(crate) fn decrypt_cached(&self, bytes: &[u8], out: &mut Decrypted) -> Result<()> {
        let id = key_of(bytes)?;
        let k = self
            .keys
            .iter()
            .find(|(i, _)| *i == id)
            .map(|(_, k)| &**k)
            .ok_or(Error::Config("a data key not loaded"))?;
        Self::open_value(k, bytes, out)
    }

    /// Unwraps the data key in a key vault document and keeps it.
    async fn unwrap_key<S: Connect>(&mut self, doc: Doc<'_>) -> Result<(KeyId, Arc<DataKey>)> {
        let id: Binary<'_> = doc.get("_id")?;
        let id: KeyId = id.bytes.try_into().map_err(|_| Error::Bson("a data key whose _id is not a UUID"))?;
        let master = MasterKey::read(doc.get("masterKey")?)?;
        let material: Binary<'_> = doc.get("keyMaterial")?;
        let mut plain = std::mem::take(&mut self.scratch);
        plain.clear();
        let r = match self.unwrap::<S>(&master, material.bytes, &mut plain).await {
            Ok(()) => DataKey::new(&plain),
            Err(e) => Err(e),
        };
        plain.fill(0);
        self.scratch = plain;
        let key = r?;
        Ok((id, self.remember(id, key)))
    }

    /// Encrypts `value` (any BSON value) with `key`.
    fn seal_value<T: ToBson + ?Sized>(
        &mut self,
        key: (KeyId, &DataKey),
        value: &T,
        algorithm: Algorithm,
        out: &mut Encrypted,
    ) -> Result<()> {
        let out = &mut out.0;
        out.clear();
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        let mut w = Writer::new(&mut buf);
        value.write_bson("", &mut w);
        let r = w.result();
        let res = r.and_then(|()| {
            // The element: its type, an empty key, then the value.
            let (&bson_type, rest) = buf.split_first().ok_or(Error::Bson("an empty value"))?;
            let plain = rest.get(1..).ok_or(Error::Bson("an empty value"))?;
            check_type(bson_type, plain, algorithm)?;
            let subtype = match algorithm {
                Algorithm::Deterministic => 1,
                Algorithm::Random => 2,
            };
            out.reserve(18 + plain.len() + 2 * BLOCK + TAG);
            out.push(subtype);
            out.extend_from_slice(&key.0);
            out.push(bson_type);
            let aad: [u8; 18] = out.as_slice().try_into().map_err(|_| Error::Bson("a header"))?;
            seal(key.1, algorithm == Algorithm::Deterministic, &aad, plain, out)
        });
        buf.fill(0);
        self.scratch = buf;
        if res.is_err() {
            out.clear();
        }
        res
    }

    /// Decrypts the payload of a subtype-6 binary with `key`.
    fn open_value(key: &DataKey, bytes: &[u8], out: &mut Decrypted) -> Result<()> {
        let doc = &mut out.doc;
        doc.clear();
        let r = Self::open_into(key, bytes, doc);
        if r.is_err() {
            doc.fill(0);
            doc.clear();
        }
        r
    }

    fn open_into(key: &DataKey, bytes: &[u8], doc: &mut Vec<u8>) -> Result<()> {
        let aad = bytes.get(..18).ok_or(Error::Bson("an encrypted value cut short"))?;
        let bson_type = *aad.get(17).ok_or(Error::Bson("an encrypted value cut short"))?;
        if !matches!(aad.first(), Some(1 | 2)) {
            return Err(Error::Unsupported("an encrypted value of a format other than FLE 1 (queryable encryption)"));
        }
        doc.extend_from_slice(&[0, 0, 0, 0, bson_type, b'v', 0]);
        open(key, aad, bytes.get(18..).unwrap_or_default(), doc)?;
        doc.push(0);
        let n = u32::try_from(doc.len()).map_err(|_| Error::Bson("a value over 4 GiB"))?;
        if let Some(h) = doc.get_mut(..4) {
            h.copy_from_slice(&n.to_le_bytes());
        }
        // Checks that the bytes are one well-formed value.
        Doc::from_bytes(doc)?.value("v")?.ok_or(Error::Bson("a decrypted value that is missing"))?;
        Ok(())
    }
}

impl<S: Connect> Core<S> {
    pub(crate) async fn create_data_key(
        &mut self,
        ce: &mut ClientEncryption,
        master: &MasterKey,
        alt_names: &[&str],
    ) -> Result<KeyId> {
        let (id, key, doc) = ce.new_key_doc::<S>(master, alt_names).await?;
        self.insert_one(&ce.vault_db, &ce.vault_coll, &doc).await?;
        ce.remember(id, key);
        Ok(id)
    }

    /// The data key `id`, from the cache or else from the key vault.
    async fn data_key(&mut self, ce: &mut ClientEncryption, id: KeyId) -> Result<Arc<DataKey>> {
        if let Some(k) = ce.cached(&id) {
            return Ok(k);
        }
        let filter = crate::doc! { "_id": Binary { subtype: 4, bytes: &id } };
        let found = self.find_one(&ce.vault_db, &ce.vault_coll, &filter, &FindOptions::default()).await?;
        let doc = found.ok_or(Error::Config("no data key with that id in the key vault"))?;
        ce.unwrap_key::<S>(doc).await.map(|(_, k)| k)
    }

    /// Loads data key `id` from the key vault into `ce`.
    pub(crate) async fn load_key(&mut self, ce: &mut ClientEncryption, id: KeyId) -> Result<()> {
        self.data_key(ce, id).await.map(|_| ())
    }

    /// The UUID of the data key with alternate name `name`, if any.
    pub(crate) async fn data_key_id(&mut self, ce: &mut ClientEncryption, name: &str) -> Result<Option<KeyId>> {
        let filter = crate::doc! { "keyAltNames": name };
        let found = self.find_one(&ce.vault_db, &ce.vault_coll, &filter, &FindOptions::default()).await?;
        match found {
            Some(doc) => {
                // A key kept already is not unwrapped again.
                let id: Binary<'_> = doc.get("_id")?;
                match KeyId::try_from(id.bytes) {
                    Ok(id) if ce.has_key(&id) => Ok(Some(id)),
                    _ => ce.unwrap_key::<S>(doc).await.map(|(id, _)| Some(id)),
                }
            }
            None => Ok(None),
        }
    }

    pub(crate) async fn encrypt<T: ToBson + ?Sized>(
        &mut self,
        ce: &mut ClientEncryption,
        value: &T,
        algorithm: Algorithm,
        key: KeyId,
        out: &mut Encrypted,
    ) -> Result<()> {
        let k = self.data_key(ce, key).await?;
        ce.seal_value((key, &k), value, algorithm, out)
    }

    pub(crate) async fn decrypt(
        &mut self,
        ce: &mut ClientEncryption,
        value: Binary<'_>,
        out: &mut Decrypted,
    ) -> Result<()> {
        if value.subtype != ENCRYPTED_SUBTYPE {
            return Err(Error::Usage("decrypt takes a binary of subtype 6"));
        }
        let k = self.data_key(ce, key_of(value.bytes)?).await?;
        ClientEncryption::open_value(&k, value.bytes, out)
    }
}

/// A master key written as the `masterKey` document.
struct MasterKeyDoc<'a>(&'a MasterKey);

impl ToBson for MasterKeyDoc<'_> {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.document(key, self);
    }
}

impl Document for MasterKeyDoc<'_> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        self.0.write(w);
    }
}

/// Refuses what libmongocrypt refuses: values with nothing to hide, values
/// already encrypted, and, deterministically, types with more than one
/// encoding of one value (floats, decimals, booleans, documents, arrays,
/// code with scope).
fn check_type(bson_type: u8, value: &[u8], algorithm: Algorithm) -> Result<()> {
    match bson_type {
        0x06 | 0x0A | 0x7F | 0xFF => Err(Error::Usage("null, undefined, MinKey and MaxKey cannot be encrypted")),
        0x05 if value.get(4) == Some(&ENCRYPTED_SUBTYPE) => Err(Error::Usage("a value encrypted already")),
        0x01 | 0x03 | 0x04 | 0x08 | 0x0F | 0x13 if algorithm == Algorithm::Deterministic => Err(Error::Usage(
            "a double, decimal, boolean, document, array or code with scope can only be encrypted at random",
        )),
        _ => Ok(()),
    }
}

/// The key a value was encrypted with, read from its binary.
fn key_of(bytes: &[u8]) -> Result<KeyId> {
    bytes.get(1..17).and_then(|k| k.try_into().ok()).ok_or(Error::Bson("an encrypted value cut short"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_round_trip_and_tampering_fails() {
        let mut ce = ClientEncryption::new("encryption.__keyVault", [7; 96]).unwrap();
        type S = dbio_core::stream::Stream;
        use dbio_core::transport::block_on as block;
        let (id, key, doc) = block(ce.new_key_doc::<S>(&MasterKey::Local, &["a"])).unwrap();
        let key = ce.remember(id, key);
        let doc = doc.as_bytes();
        // The key vault document unwraps to the same key.
        let mut again = ClientEncryption::new("x.y", [7; 96]).unwrap();
        let (id2, _) = block(again.unwrap_key::<S>(Doc::from_bytes(doc).unwrap())).unwrap();
        assert_eq!(id, id2);
        let mut wrong = ClientEncryption::new("x.y", [8; 96]).unwrap();
        assert!(block(wrong.unwrap_key::<S>(Doc::from_bytes(doc).unwrap())).is_err());

        for algo in [Algorithm::Deterministic, Algorithm::Random] {
            let e = seal_v(&mut ce, (id, &key), "123-45-6789", algo).unwrap();
            assert_eq!(e.key_id(), Some(id));
            let d = open_v(&key, e.as_bytes()).unwrap();
            assert_eq!(d.value().unwrap(), Bson::String("123-45-6789"));
            let mut bad = e.as_bytes().to_vec();
            let last = bad.len() - 40;
            bad[last] ^= 1;
            assert!(open_v(&key, &bad).is_err());
            for n in 0..bad.len() {
                let _ = open_v(&key, &bad[..n]);
            }
        }
        let a = seal_v(&mut ce, (id, &key), &42i64, Algorithm::Deterministic).unwrap();
        let b = seal_v(&mut ce, (id, &key), &42i64, Algorithm::Deterministic).unwrap();
        assert_eq!(a, b);
        let c = seal_v(&mut ce, (id, &key), &42i64, Algorithm::Random).unwrap();
        assert_ne!(a, c);
        assert_eq!(open_v(&key, c.as_bytes()).unwrap().value().unwrap(), Bson::Int64(42));
    }

    fn seal_v<T: ToBson + ?Sized>(
        ce: &mut ClientEncryption,
        key: (KeyId, &DataKey),
        v: &T,
        a: Algorithm,
    ) -> Result<Encrypted> {
        let mut e = Encrypted::new();
        ce.seal_value(key, v, a, &mut e).map(|()| e)
    }

    fn open_v(key: &DataKey, b: &[u8]) -> Result<Decrypted> {
        let mut d = Decrypted::new();
        ClientEncryption::open_value(key, b, &mut d).map(|()| d)
    }

    fn unhex(parts: &[&str]) -> Vec<u8> {
        let h: String = parts.concat();
        (0..h.len()).step_by(2).map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap()).collect()
    }

    /// Made by pymongo with libmongocrypt 1.21: a `local` data key wrapped by
    /// the master key 0x5a × 96, and values encrypted with it.
    #[test]
    fn reads_and_writes_what_libmongocrypt_does() {
        let key_doc = unhex(&[
            "47010000055f69640010000000041315b8b40b4242fcbfdcb78104136a1f046b6579416c744e616d",
            "6573000f0000000230000300000070790000056b65794d6174657269616c00a000000000212a575f",
            "ceafd0118bca7cca56dc4b1bdb69b35b7b3fb89a67ab423e1215b059ef41c1ea4ad1630da43b1d8b",
            "2dcf4e44d0ecd1078d444602a9a8429815021f528368dbbf880e8edb83bdf9bf8ea3e6ead10bd3be",
            "414a2b3346cd362a07954f28a9644c8b4bb668102fde5f6250a7cff26f70507867cf736a1996dcc4",
            "8412ad07604370a1bb88c41c154cc0cef4f5b63a7009f2207e98b41baba0cb900c3afce109637265",
            "6174696f6e4461746500f9ef6992a2010000097570646174654461746500f9ef6992a20100001073",
            "74617475730000000000036d61737465724b657900190000000270726f766964657200060000006c",
            "6f63616c000000",
        ]);
        let det_str = unhex(&[
            "011315b8b40b4242fcbfdcb78104136a1f02559d5debb736ae8bdc844c62a37730dd6dbbdc9bcf1c",
            "8517dcde6bfcbf598372567269305062baa168bea4530ca63ec8bb3134a196bbe2d043325428c471",
            "28fd",
        ]);
        let det_i32 = unhex(&[
            "011315b8b40b4242fcbfdcb78104136a1f101a3cb6467ef7d632b10d51620a72376f8a711d4ec44c",
            "450732ab79e9a0d610f1db01dc962f0ec5d9013bec550e56b42d63d0b9ecb09994588d9763491f75",
            "c24c",
        ]);
        let rnd_doc = unhex(&[
            "021315b8b40b4242fcbfdcb78104136a1f032ae1fd60138ec723a9162bc2e4621464dba555d94517",
            "1050cd9a03e970fe52542d5c887a24acb2cfe64acd0d80e97aa29ae0212faef73c889bdbb2cb3eaa",
            "2005",
        ]);
        let mut ce = ClientEncryption::new("interop.vault", [0x5a; 96]).unwrap();
        let (id, key) = dbio_core::transport::block_on(
            ce.unwrap_key::<dbio_core::stream::Stream>(Doc::from_bytes(&key_doc).unwrap()),
        )
        .unwrap();
        assert_eq!(key_of(&det_str).unwrap(), id);
        let v = open_v(&key, &det_str).unwrap();
        assert_eq!(v.get::<&str>().unwrap(), "hello");
        assert_eq!(open_v(&key, &det_i32).unwrap().get::<i32>().unwrap(), 42);
        let d = open_v(&key, &rnd_doc).unwrap();
        assert_eq!(d.get::<Doc<'_>>().unwrap().get::<i32>("a").unwrap(), 1);
        // Deterministic values come out byte for byte the same.
        assert_eq!(seal_v(&mut ce, (id, &key), "hello", Algorithm::Deterministic).unwrap().as_bytes(), &det_str[..]);
        assert_eq!(seal_v(&mut ce, (id, &key), &42i32, Algorithm::Deterministic).unwrap().as_bytes(), &det_i32[..]);
        // What libmongocrypt refuses.
        assert!(seal_v(&mut ce, (id, &key), &1.5f64, Algorithm::Deterministic).is_err());
        assert!(seal_v(&mut ce, (id, &key), &1.5f64, Algorithm::Random).is_ok());
        assert!(seal_v(&mut ce, (id, &key), &true, Algorithm::Deterministic).is_err());
        assert!(seal_v(&mut ce, (id, &key), &Bson::Null, Algorithm::Random).is_err());
        let e = seal_v(&mut ce, (id, &key), "x", Algorithm::Random).unwrap();
        assert!(seal_v(&mut ce, (id, &key), &e, Algorithm::Random).is_err());
    }
}
