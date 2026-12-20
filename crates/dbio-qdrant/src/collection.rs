//! Collections: their configuration, and what Qdrant says of them.

use crate::error::{Error, Result};
use crate::proto::{self, Fields};

/// How vectors are compared.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Distance {
    /// Cosine similarity.
    #[default]
    Cosine = 1,
    /// Euclidean distance.
    Euclid = 2,
    /// Dot product.
    Dot = 3,
    /// Manhattan distance.
    Manhattan = 4,
}

/// A collection's vectors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VectorParams {
    /// The number of dimensions.
    pub size: u64,
    /// How they are compared.
    pub distance: Distance,
    /// Keeps the vectors on disk rather than in memory.
    pub on_disk: bool,
}

impl VectorParams {
    fn write(&self, b: &mut Vec<u8>) -> Result<()> {
        proto::uint(b, 1, self.size);
        proto::uint(b, 2, self.distance as u64);
        if self.on_disk {
            proto::boolean(b, 5, true);
        }
        Ok(())
    }
}

/// A collection to create.
///
/// ```
/// use dbio_qdrant::{CollectionConfig, Distance, VectorParams};
///
/// let c = CollectionConfig {
///     name: "books",
///     vectors: Some(VectorParams { size: 384, distance: Distance::Cosine, ..Default::default() }),
///     ..Default::default()
/// };
/// # let _ = c;
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct CollectionConfig<'a> {
    /// The name.
    pub name: &'a str,
    /// The vectors, for a collection of one unnamed vector per point.
    pub vectors: Option<VectorParams>,
    /// The named vectors, for several per point.
    pub named_vectors: &'a [(&'a str, VectorParams)],
    /// The names of the sparse vectors, such as for BM25 or SPLADE.
    pub sparse_vectors: &'a [&'a str],
    /// How many shards, if not the default.
    pub shard_number: u32,
    /// How many copies of each shard, if not the default.
    pub replication_factor: u32,
    /// Keeps payloads on disk.
    pub on_disk_payload: bool,
    /// Shards by user-defined keys ([`ShardKey`](crate::ShardKey)) rather
    /// than by point id: each key's shards are made with
    /// `create_shard_key`, and writes name the key they go to.
    pub custom_sharding: bool,
}

impl CollectionConfig<'_> {
    pub(crate) fn write(&self, b: &mut Vec<u8>) -> Result<()> {
        if self.vectors.is_some() && !self.named_vectors.is_empty() {
            return Err(Error::Usage("a collection takes vectors or named vectors, not both"));
        }
        if self.vectors.is_none() && self.named_vectors.is_empty() && self.sparse_vectors.is_empty() {
            return Err(Error::Usage("a collection needs vectors, named vectors or sparse vectors"));
        }
        proto::bytes(b, 1, self.name.as_bytes());
        if self.shard_number > 0 {
            proto::uint(b, 7, u64::from(self.shard_number));
        }
        if self.on_disk_payload {
            proto::boolean(b, 8, true);
        }
        if let Some(v) = self.vectors {
            proto::message(b, 10, |b| proto::message(b, 1, |b| v.write(b)))?;
        } else if !self.named_vectors.is_empty() {
            proto::message(b, 10, |b| {
                proto::message(b, 2, |b| {
                    for (name, v) in self.named_vectors {
                        proto::message(b, 1, |b| {
                            proto::bytes(b, 1, name.as_bytes());
                            proto::message(b, 2, |b| v.write(b))
                        })?;
                    }
                    Ok(())
                })
            })?;
        }
        if self.replication_factor > 0 {
            proto::uint(b, 11, u64::from(self.replication_factor));
        }
        if self.custom_sharding {
            // ShardingMethod::Custom.
            proto::uint(b, 15, 1);
        }
        if !self.sparse_vectors.is_empty() {
            proto::message(b, 16, |b| {
                for name in self.sparse_vectors {
                    proto::message(b, 1, |b| {
                        proto::bytes(b, 1, name.as_bytes());
                        proto::message(b, 2, |_| Ok(()))
                    })?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

/// A collection's health.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CollectionStatus {
    /// Not said.
    #[default]
    Unknown,
    /// Ready.
    Green,
    /// Optimizing.
    Yellow,
    /// Failed.
    Red,
    /// Optimizations pending.
    Grey,
}

/// What Qdrant says of a collection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CollectionInfo {
    /// Its health.
    pub status: CollectionStatus,
    /// How many points it has, about.
    pub points_count: u64,
    /// How many vectors are indexed.
    pub indexed_vectors_count: u64,
    /// How many segments it has.
    pub segments_count: u64,
}

impl CollectionInfo {
    pub(crate) fn read(b: &[u8]) -> Result<Self> {
        let mut info = CollectionInfo::default();
        let mut f = Fields::new(crate::value::sub(b, 1)?);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => {
                    info.status = match v.u64()? {
                        1 => CollectionStatus::Green,
                        2 => CollectionStatus::Yellow,
                        3 => CollectionStatus::Red,
                        4 => CollectionStatus::Grey,
                        _ => CollectionStatus::Unknown,
                    }
                }
                4 => info.segments_count = v.u64()?,
                9 => info.points_count = v.u64()?,
                10 => info.indexed_vectors_count = v.u64()?,
                _ => {}
            }
        }
        Ok(info)
    }
}

/// The kind of a payload index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldType {
    /// Keywords, matched exactly.
    Keyword = 0,
    /// Integers.
    Integer = 1,
    /// Floating-point numbers.
    Float = 2,
    /// Geographic points.
    Geo = 3,
    /// Full text.
    Text = 4,
    /// Booleans.
    Bool = 5,
    /// Dates and times.
    Datetime = 6,
    /// UUIDs.
    Uuid = 7,
}

/// The outcome of a write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Update {
    /// The operation's number.
    pub operation_id: u64,
    /// Whether the write is done (asked with `wait`), rather than only
    /// accepted.
    pub completed: bool,
}

impl Update {
    pub(crate) fn read(b: &[u8]) -> Result<Self> {
        let mut u = Update::default();
        let mut f = Fields::new(crate::value::sub(b, 1)?);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => u.operation_id = v.u64()?,
                2 => u.completed = v.u64()? == 2,
                _ => {}
            }
        }
        Ok(u)
    }
}
