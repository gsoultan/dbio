//! The Query API (`/qdrant.Points/Query` and its batch and grouped forms):
//! nearest, recommend, discover, context, order by, fusion and sampling,
//! over prefetches nested as deep as needed. Written from borrowed parts:
//! building a query allocates nothing.

use crate::error::{Error, Result};
use crate::filter::{Filter, write_opt};
use crate::point::{PointId, Points};
use crate::proto::{self, Fields};

/// How deep prefetches may nest.
const MAX_DEPTH: usize = 16;

/// A vector to query with: given, or a stored point's.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Input<'a> {
    /// A stored point's vector, by its id.
    Id(PointId<'a>),
    /// A dense vector.
    Dense(&'a [f32]),
    /// A sparse vector: `values` at `indices`.
    Sparse {
        /// Where the values are.
        indices: &'a [u32],
        /// The values.
        values: &'a [f32],
    },
    /// Several dense vectors, for a multivector field.
    MultiDense(&'a [&'a [f32]]),
}

impl Input<'_> {
    /// Writes a `VectorInput` as `field`.
    fn write(&self, b: &mut Vec<u8>, field: u32) -> Result<()> {
        proto::message(b, field, |b| match *self {
            Input::Id(id) => id.write(b, 1),
            Input::Dense(v) => proto::message(b, 2, |b| {
                proto::floats(b, 1, v);
                Ok(())
            }),
            Input::Sparse { indices, values } => {
                if indices.len() != values.len() {
                    return Err(Error::Usage("a sparse vector with more indices than values, or fewer"));
                }
                proto::message(b, 3, |b| {
                    proto::floats(b, 1, values);
                    proto::varints(b, 2, indices.iter().map(|&i| u64::from(i)));
                    Ok(())
                })
            }
            Input::MultiDense(vs) => proto::message(b, 4, |b| {
                for v in vs {
                    proto::message(b, 1, |b| {
                        proto::floats(b, 1, v);
                        Ok(())
                    })?;
                }
                Ok(())
            }),
        })
    }
}

/// How the results of several prefetches are fused into one ranking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Fusion {
    /// Reciprocal rank fusion.
    #[default]
    Rrf,
    /// Distribution-based score fusion.
    Dbsf,
}

/// How a recommendation uses its examples.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RecommendStrategy {
    /// Averages the positive and negative examples into one vector.
    #[default]
    AverageVector,
    /// Scores each candidate against every example.
    BestScore,
}

/// What a query asks for.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum QueryKind<'a> {
    /// The points nearest a vector.
    Nearest(Input<'a>),
    /// The points like the positive examples and unlike the negative ones.
    Recommend {
        /// Examples to come near.
        positive: &'a [Input<'a>],
        /// Examples to keep away from.
        negative: &'a [Input<'a>],
        /// How the examples are used.
        strategy: RecommendStrategy,
    },
    /// The points nearest `target` within the space the pairs mark out.
    Discover {
        /// What to come near.
        target: Input<'a>,
        /// Pairs of a positive and a negative example.
        context: &'a [(Input<'a>, Input<'a>)],
    },
    /// The points in the positive side of every pair.
    Context(&'a [(Input<'a>, Input<'a>)]),
    /// The points in the order of a payload field, which must be indexed.
    OrderBy {
        /// The field.
        key: &'a str,
        /// Largest first.
        descending: bool,
    },
    /// The prefetches' results fused into one ranking.
    Fusion(Fusion),
    /// Points picked at random.
    Sample,
}

impl QueryKind<'_> {
    /// Writes a `Query` as `field`.
    fn write(&self, b: &mut Vec<u8>, field: u32) -> Result<()> {
        let pairs = |b: &mut Vec<u8>, field: u32, ps: &[(Input<'_>, Input<'_>)]| {
            proto::message(b, field, |b| {
                for (pos, neg) in ps {
                    proto::message(b, 1, |b| {
                        pos.write(b, 1)?;
                        neg.write(b, 2)
                    })?;
                }
                Ok(())
            })
        };
        proto::message(b, field, |b| match *self {
            QueryKind::Nearest(v) => v.write(b, 1),
            QueryKind::Recommend { positive, negative, strategy } => proto::message(b, 2, |b| {
                for v in positive {
                    v.write(b, 1)?;
                }
                for v in negative {
                    v.write(b, 2)?;
                }
                if strategy == RecommendStrategy::BestScore {
                    proto::uint(b, 3, 1);
                }
                Ok(())
            }),
            QueryKind::Discover { target, context } => proto::message(b, 3, |b| {
                target.write(b, 1)?;
                pairs(b, 2, context)
            }),
            QueryKind::Context(ps) => pairs(b, 4, ps),
            QueryKind::OrderBy { key, descending } => proto::message(b, 5, |b| {
                proto::bytes(b, 1, key.as_bytes());
                if descending {
                    proto::uint(b, 2, 1);
                }
                Ok(())
            }),
            // An enum's 0 is written all the same: it is a oneof member.
            QueryKind::Fusion(f) => {
                proto::uint(b, 6, if f == Fusion::Dbsf { 1 } else { 0 });
                Ok(())
            }
            QueryKind::Sample => {
                proto::uint(b, 7, 0);
                Ok(())
            }
        })
    }
}

/// A sub-query whose results the query (or its parent prefetch) works on.
#[derive(Clone, Copy, Debug, Default)]
pub struct Prefetch<'a> {
    /// Prefetches of its own.
    pub prefetch: &'a [Prefetch<'a>],
    /// What it asks for; `None` takes points in id order.
    pub query: Option<QueryKind<'a>>,
    /// Which named vector it compares; empty for the unnamed one.
    pub using: &'a str,
    /// Limits it to the points the filter selects.
    pub filter: Option<&'a Filter<'a>>,
    /// Leaves out points scoring worse.
    pub score_threshold: Option<f32>,
    /// How many it keeps: 10 if 0.
    pub limit: u64,
}

impl Prefetch<'_> {
    fn write(&self, b: &mut Vec<u8>, field: u32, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Usage("prefetches nested too deep"));
        }
        proto::message(b, field, |b| {
            for p in self.prefetch {
                p.write(b, 1, depth + 1)?;
            }
            if let Some(q) = &self.query {
                q.write(b, 2)?;
            }
            if !self.using.is_empty() {
                proto::bytes(b, 3, self.using.as_bytes());
            }
            write_opt(b, 4, self.filter)?;
            if let Some(t) = self.score_threshold {
                proto::float(b, 6, t);
            }
            if self.limit > 0 {
                proto::uint(b, 7, self.limit);
            }
            Ok(())
        })
    }
}

/// A query of the Query API: what it asks for, on what prefetched, and
/// what comes back.
///
/// ```
/// use dbio_qdrant::{Fusion, Input, Prefetch, Query, QueryKind};
///
/// // Hybrid search: dense and sparse candidates, fused by rank.
/// let prefetch = [
///     Prefetch { query: Some(QueryKind::Nearest(Input::Dense(&[0.1, 0.9]))), using: "dense", limit: 20, ..Default::default() },
///     Prefetch {
///         query: Some(QueryKind::Nearest(Input::Sparse { indices: &[7, 42], values: &[0.5, 0.3] })),
///         using: "sparse",
///         limit: 20,
///         ..Default::default()
///     },
/// ];
/// let q = Query { prefetch: &prefetch, query: Some(QueryKind::Fusion(Fusion::Rrf)), limit: 5, with_payload: true, ..Default::default() };
/// # let _ = q;
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct Query<'a> {
    /// Sub-queries whose results this one works on.
    pub prefetch: &'a [Prefetch<'a>],
    /// What it asks for; `None` takes points in id order.
    pub query: Option<QueryKind<'a>>,
    /// Which named vector it compares; empty for the unnamed one.
    pub using: &'a str,
    /// Limits it to the points the filter selects.
    pub filter: Option<&'a Filter<'a>>,
    /// Leaves out points scoring worse.
    pub score_threshold: Option<f32>,
    /// How many to return: 10 if 0.
    pub limit: u64,
    /// How many of the first to skip.
    pub offset: u64,
    /// Returns each point's payload.
    pub with_payload: bool,
    /// Returns each point's vectors.
    pub with_vectors: bool,
    /// Widens the search for better recall at more cost.
    pub hnsw_ef: u64,
    /// Compares with every point instead of using the index.
    pub exact: bool,
}

/// A `WithPayloadSelector` or `WithVectorsSelector`: on or off.
fn selector(b: &mut Vec<u8>, field: u32, on: bool) -> Result<()> {
    proto::message(b, field, |b| {
        proto::boolean(b, 1, on);
        Ok(())
    })
}

impl Query<'_> {
    /// Writes the fields of a `QueryPoints`, or with `groups` of a
    /// `QueryPointGroups`, whose later fields are numbered otherwise.
    pub(crate) fn write(&self, b: &mut Vec<u8>, collection: &str, groups: Option<(&str, u64)>) -> Result<()> {
        proto::bytes(b, 1, collection.as_bytes());
        for p in self.prefetch {
            p.write(b, 2, 1)?;
        }
        if let Some(q) = &self.query {
            q.write(b, 3)?;
        }
        if !self.using.is_empty() {
            proto::bytes(b, 4, self.using.as_bytes());
        }
        write_opt(b, 5, self.filter)?;
        if self.hnsw_ef > 0 || self.exact {
            proto::message(b, 6, |b| {
                if self.hnsw_ef > 0 {
                    proto::uint(b, 1, self.hnsw_ef);
                }
                if self.exact {
                    proto::boolean(b, 2, true);
                }
                Ok(())
            })?;
        }
        if let Some(t) = self.score_threshold {
            proto::float(b, 7, t);
        }
        match groups {
            None => {
                if self.limit > 0 {
                    proto::uint(b, 8, self.limit);
                }
                if self.offset > 0 {
                    proto::uint(b, 9, self.offset);
                }
                selector(b, 10, self.with_vectors)?;
                selector(b, 11, self.with_payload)
            }
            Some((group_by, group_size)) => {
                if self.offset > 0 {
                    return Err(Error::Usage("a grouped query takes no offset"));
                }
                selector(b, 8, self.with_payload)?;
                selector(b, 9, self.with_vectors)?;
                if self.limit > 0 {
                    proto::uint(b, 11, self.limit);
                }
                if group_size > 0 {
                    proto::uint(b, 12, group_size);
                }
                proto::bytes(b, 13, group_by.as_bytes());
                Ok(())
            }
        }
    }
}

/// The results of a batch of queries, one [`Points`] each, in order.
#[derive(Debug)]
pub struct Batches<'a> {
    fields: Fields<'a>,
}

impl<'a> Batches<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        Batches { fields: Fields::new(b) }
    }

    /// The next query's points.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Points<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 1 {
                return Ok(Some(Points::new(v.bytes()?, 1, 6, 3)));
            }
        }
        Ok(None)
    }
}

/// A group's key: the payload value its points share.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupKey<'a> {
    /// A whole number of one sign or the other.
    Unsigned(u64),
    /// A whole number.
    Integer(i64),
    /// Text.
    Str(&'a str),
}

/// A group of a grouped query: its key and its best points.
#[derive(Debug)]
pub struct Group<'a> {
    /// The value its points share.
    pub key: GroupKey<'a>,
    /// Its points, best first.
    pub hits: Points<'a>,
}

/// The groups of a grouped query, read where they lie.
#[derive(Debug)]
pub struct Groups<'a> {
    fields: Fields<'a>,
}

impl<'a> Groups<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Result<Self> {
        let result = Fields::new(b).find(1)?.map(|v| v.bytes()).transpose()?.unwrap_or_default();
        Ok(Groups { fields: Fields::new(result) })
    }

    /// The next group.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Group<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n != 1 {
                continue;
            }
            let g = v.bytes()?;
            let mut key = GroupKey::Str("");
            if let Some(id) = Fields::new(g).find(1)? {
                let mut f = Fields::new(id.bytes()?);
                while let Some((n, v)) = f.next()? {
                    key = match n {
                        1 => GroupKey::Unsigned(v.u64()?),
                        2 => GroupKey::Integer(v.i64()?),
                        3 => GroupKey::Str(v.str()?),
                        _ => key,
                    };
                }
            }
            return Ok(Some(Group { key, hits: Points::new(g, 2, 6, 3) }));
        }
        Ok(None)
    }
}

/// The aliases of a response, `(alias, collection)`, read where they lie.
#[derive(Debug)]
pub struct Aliases<'a> {
    fields: Fields<'a>,
}

impl<'a> Aliases<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        Aliases { fields: Fields::new(b) }
    }

    /// The next alias and the collection it names.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(&'a str, &'a str)>> {
        while let Some((n, v)) = self.fields.next()? {
            if n != 1 {
                continue;
            }
            let (mut alias, mut collection) = ("", "");
            let mut f = Fields::new(v.bytes()?);
            while let Some((n, v)) = f.next()? {
                match n {
                    1 => alias = v.str()?,
                    2 => collection = v.str()?,
                    _ => {}
                }
            }
            return Ok(Some((alias, collection)));
        }
        Ok(None)
    }
}

/// A change to the aliases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AliasChange<'a> {
    /// Makes `alias` name `collection`.
    Create {
        /// The collection.
        collection: &'a str,
        /// Its new name.
        alias: &'a str,
    },
    /// Renames an alias.
    Rename {
        /// Its name now.
        from: &'a str,
        /// Its new name.
        to: &'a str,
    },
    /// Deletes an alias.
    Delete(&'a str),
}

/// Writes a `ChangeAliases`: every change applied at once.
pub(crate) fn write_alias_changes(b: &mut Vec<u8>, changes: &[AliasChange<'_>]) -> Result<()> {
    for c in changes {
        proto::message(b, 1, |b| match *c {
            AliasChange::Create { collection, alias } => proto::message(b, 1, |b| {
                proto::bytes(b, 1, collection.as_bytes());
                proto::bytes(b, 2, alias.as_bytes());
                Ok(())
            }),
            AliasChange::Rename { from, to } => proto::message(b, 2, |b| {
                proto::bytes(b, 1, from.as_bytes());
                proto::bytes(b, 2, to.as_bytes());
                Ok(())
            }),
            AliasChange::Delete(alias) => proto::message(b, 3, |b| {
                proto::bytes(b, 1, alias.as_bytes());
                Ok(())
            }),
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link<'a>(ps: &'a [Prefetch<'a>]) -> Prefetch<'a> {
        Prefetch { prefetch: ps, ..Default::default() }
    }

    #[test]
    fn written() {
        let mut b = Vec::new();
        let q = Query { query: Some(QueryKind::Fusion(Fusion::Rrf)), limit: 3, ..Default::default() };
        q.write(&mut b, "c", None).unwrap();
        // The collection, then a Query holding fusion 0, written all the same.
        assert_eq!(&b[..7], &[0x0a, 1, b'c', 0x1a, 2, 6 << 3, 0]);
        let p1 = [link(&[])];
        let p2 = [link(&p1)];
        let p3 = [link(&p2)];
        assert!(Query { prefetch: &p3, ..Default::default() }.write(&mut Vec::new(), "c", None).is_ok());
        let bad = Input::Sparse { indices: &[1, 2], values: &[1.0] };
        let q = Query { query: Some(QueryKind::Nearest(bad)), ..Default::default() };
        assert!(q.write(&mut Vec::new(), "c", None).is_err());
        let q = Query { offset: 1, ..Default::default() };
        assert!(q.write(&mut Vec::new(), "c", Some(("g", 2))).is_err());
    }

    #[test]
    fn too_deep() {
        // 18 levels, built by hand.
        let l0 = [link(&[])];
        let l1 = [link(&l0)];
        let l2 = [link(&l1)];
        let l3 = [link(&l2)];
        let l4 = [link(&l3)];
        let l5 = [link(&l4)];
        let l6 = [link(&l5)];
        let l7 = [link(&l6)];
        let l8 = [link(&l7)];
        let l9 = [link(&l8)];
        let l10 = [link(&l9)];
        let l11 = [link(&l10)];
        let l12 = [link(&l11)];
        let l13 = [link(&l12)];
        let l14 = [link(&l13)];
        let l15 = [link(&l14)];
        let l16 = [link(&l15)];
        let l17 = [link(&l16)];
        assert!(Query { prefetch: &l17, ..Default::default() }.write(&mut Vec::new(), "c", None).is_err());
        assert!(Query { prefetch: &l13, ..Default::default() }.write(&mut Vec::new(), "c", None).is_ok());
    }
}
