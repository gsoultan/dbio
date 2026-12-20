//! Custom sharding by user-defined keys, and snapshots.

use crate::error::{Error, Result};
use crate::proto::{self, Fields};

/// A user-defined shard key, for a collection created with
/// [`CollectionConfig::custom_sharding`](crate::CollectionConfig).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardKey<'a> {
    /// A string key.
    Keyword(&'a str),
    /// A number key.
    Number(u64),
}

impl<'a> ShardKey<'a> {
    /// Writes the key as message field `field`.
    pub(crate) fn write(&self, b: &mut Vec<u8>, field: u32) -> Result<()> {
        proto::message(b, field, |b| {
            match *self {
                ShardKey::Keyword(k) => proto::bytes(b, 1, k.as_bytes()),
                ShardKey::Number(n) => proto::uint(b, 2, n),
            }
            Ok(())
        })
    }

    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut f = Fields::new(b);
        let mut key = None;
        while let Some((n, v)) = f.next()? {
            match n {
                1 => key = Some(ShardKey::Keyword(v.str()?)),
                2 => key = Some(ShardKey::Number(v.u64()?)),
                _ => {}
            }
        }
        key.ok_or(Error::Protocol("a shard key with no key"))
    }
}

impl<'a> From<&'a str> for ShardKey<'a> {
    fn from(s: &'a str) -> Self {
        ShardKey::Keyword(s)
    }
}

impl From<u64> for ShardKey<'_> {
    fn from(n: u64) -> Self {
        ShardKey::Number(n)
    }
}

/// How a shard key's shards are laid out: zero takes the server's default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardKeyOptions<'a> {
    /// Shards to create for the key.
    pub shards: u32,
    /// Copies of each.
    pub replication_factor: u32,
    /// The peers allowed to hold them; empty for any.
    pub placement: &'a [u64],
}

/// Encodes a `ShardKeySelector`'s body: `keys`, and the key to fall back
/// to when one of them has no shards yet.
pub(crate) fn selector(out: &mut Vec<u8>, keys: &[ShardKey<'_>], fallback: Option<ShardKey<'_>>) -> Result<()> {
    out.clear();
    for k in keys {
        k.write(out, 1)?;
    }
    if let Some(k) = fallback {
        k.write(out, 2)?;
    }
    Ok(())
}

/// The shard keys of a collection, read where they lie.
#[derive(Debug)]
pub struct ShardKeys<'a> {
    fields: Fields<'a>,
}

impl<'a> ShardKeys<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        ShardKeys { fields: Fields::new(b) }
    }

    /// The next key.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<ShardKey<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n != 1 {
                continue;
            }
            return match Fields::new(v.bytes()?).find(1)? {
                Some(k) => ShardKey::read(k.bytes()?).map(Some),
                None => Err(Error::Protocol("a shard key with no key")),
            };
        }
        Ok(None)
    }
}

/// A snapshot, of a collection or of the whole storage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot<'a> {
    /// Its file name, which names it to [`delete_snapshot`] and the REST
    /// download.
    ///
    /// [`delete_snapshot`]: crate::Conn::delete_snapshot
    pub name: &'a str,
    /// When it was made, in seconds since the Unix epoch.
    pub created: i64,
    /// Its size in bytes.
    pub size: u64,
    /// Its SHA-256, in hex, when the server gave one.
    pub checksum: Option<&'a str>,
}

impl<'a> Snapshot<'a> {
    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut s = Snapshot::default();
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => s.name = v.str()?,
                2 => {
                    if let Some(t) = Fields::new(v.bytes()?).find(1)? {
                        s.created = t.i64()?;
                    }
                }
                3 => s.size = v.u64()?,
                4 => s.checksum = Some(v.str()?),
                _ => {}
            }
        }
        Ok(s)
    }

    /// The snapshot in a `CreateSnapshotResponse`.
    pub(crate) fn created_in(b: &'a [u8]) -> Result<Self> {
        match Fields::new(b).find(1)? {
            Some(v) => Snapshot::read(v.bytes()?),
            None => Err(Error::Protocol("a snapshot reply with no snapshot")),
        }
    }
}

/// Snapshots, read where they lie.
#[derive(Debug)]
pub struct Snapshots<'a> {
    fields: Fields<'a>,
}

impl<'a> Snapshots<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        Snapshots { fields: Fields::new(b) }
    }

    /// The next snapshot.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Snapshot<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 1 {
                return Snapshot::read(v.bytes()?).map(Some);
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_and_snapshots_read_back() {
        let mut sel = Vec::new();
        selector(&mut sel, &[ShardKey::Keyword("eu"), 7u64.into()], Some("default".into())).unwrap();
        let mut f = Fields::new(&sel);
        let mut keys = Vec::new();
        while let Some((n, v)) = f.next().unwrap() {
            keys.push((n, ShardKey::read(v.bytes().unwrap()).unwrap()));
        }
        assert_eq!(keys, [(1, ShardKey::Keyword("eu")), (1, ShardKey::Number(7)), (2, ShardKey::Keyword("default"))]);
        // A ListShardKeysResponse of two.
        let mut list = Vec::new();
        for k in [ShardKey::Number(3), ShardKey::Keyword("x")] {
            proto::message(&mut list, 1, |b| k.write(b, 1)).unwrap();
        }
        proto::double(&mut list, 2, 0.5);
        let mut ks = ShardKeys::new(&list);
        assert_eq!(ks.next().unwrap(), Some(ShardKey::Number(3)));
        assert_eq!(ks.next().unwrap(), Some(ShardKey::Keyword("x")));
        assert_eq!(ks.next().unwrap(), None);
        // A ListSnapshotsResponse.
        let mut desc = Vec::new();
        proto::bytes(&mut desc, 1, b"c-1.snapshot");
        proto::message(&mut desc, 2, |b| {
            proto::int(b, 1, 1_700_000_000);
            Ok(())
        })
        .unwrap();
        proto::int(&mut desc, 3, 4096);
        proto::bytes(&mut desc, 4, b"ab12");
        let mut resp = Vec::new();
        proto::bytes(&mut resp, 1, &desc);
        proto::double(&mut resp, 2, 0.1);
        let want = Snapshot { name: "c-1.snapshot", created: 1_700_000_000, size: 4096, checksum: Some("ab12") };
        assert_eq!(Snapshots::new(&resp).next().unwrap(), Some(want));
        assert_eq!(Snapshot::created_in(&resp).unwrap(), want);
        // Broken at every byte: an error or a result, never a panic.
        for cut in 0..resp.len() {
            let mut s = Snapshots::new(&resp[..cut]);
            while let Ok(Some(_)) = s.next() {}
            let mut k = ShardKeys::new(&list[..cut.min(list.len())]);
            while let Ok(Some(_)) = k.next() {}
        }
    }
}
