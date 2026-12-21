//! Aggregations over gRPC (`weaviate.v1.Weaviate/Aggregate`, Weaviate 1.29
//! and newer), and batches of references (`BatchReferences`, 1.33 and
//! newer).

use super::proto::{self, Fields, Val};
use super::{GrpcValue, write_filter, write_hybrid, write_near_object, write_near_vector};
use crate::error::{Error, Result};
use crate::filter::Where;
use crate::search::{Hybrid, NearObject, NearVector};

/// What a property is, which says what of it can be aggregated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum GrpcPropKind {
    /// `int`: `count`, `type`, `sum`, `mean`, `mode`, `median`, `maximum`,
    /// `minimum`.
    #[default]
    Int,
    /// `number`: as `Int`, in floats.
    Number,
    /// `text`: `count`, `type`, `topOccurrences`.
    Text,
    /// `boolean`: `count`, `type`, `totalTrue`, `totalFalse`,
    /// `percentageTrue`, `percentageFalse`.
    Boolean,
    /// `date`: `count`, `type`, `median`, `mode`, `maximum`, `minimum`,
    /// as RFC 3339 text.
    Date,
    /// A reference: `type`, `pointingTo`.
    Reference,
}

impl GrpcPropKind {
    /// The `oneof` field of an aggregation of this kind.
    fn field(self) -> u32 {
        match self {
            GrpcPropKind::Int => 2,
            GrpcPropKind::Number => 3,
            GrpcPropKind::Text => 4,
            GrpcPropKind::Boolean => 5,
            GrpcPropKind::Date => 6,
            GrpcPropKind::Reference => 7,
        }
    }

    /// The field of metric `name` in a request (`ask`) or a reply.
    fn metric(self, name: &str, ask: bool) -> Option<u32> {
        use GrpcPropKind::*;
        Some(match (self, name) {
            (Reference, "type") => 1,
            (Reference, "pointingTo") => 2,
            (Reference, _) => return None,
            (_, "count") => 1,
            (_, "type") => 2,
            (Int | Number, "sum") if ask => 3,
            (Int | Number, "mean") if ask => 4,
            (Int | Number, "mode") if ask => 5,
            (Int | Number, "median") if ask => 6,
            (Int | Number, "maximum") if ask => 7,
            (Int | Number, "minimum") if ask => 8,
            (Int | Number, "mean") => 3,
            (Int | Number, "median") => 4,
            (Int | Number, "mode") => 5,
            (Int | Number, "maximum") => 6,
            (Int | Number, "minimum") => 7,
            (Int | Number, "sum") => 8,
            (Text, "topOccurrences") => 3,
            (Boolean, "totalTrue") => 3,
            (Boolean, "totalFalse") => 4,
            (Boolean, "percentageTrue") => 5,
            (Boolean, "percentageFalse") => 6,
            (Date, "median") => 3,
            (Date, "mode") => 4,
            (Date, "maximum") => 5,
            (Date, "minimum") => 6,
            _ => return None,
        })
    }

    /// Every metric of the kind, by name.
    fn all(self) -> &'static [&'static str] {
        use GrpcPropKind::*;
        match self {
            Int | Number => &["count", "type", "sum", "mean", "mode", "median", "maximum", "minimum"],
            Text => &["count", "type", "topOccurrences"],
            Boolean => &["count", "type", "totalTrue", "totalFalse", "percentageTrue", "percentageFalse"],
            Date => &["count", "type", "median", "mode", "maximum", "minimum"],
            Reference => &["type", "pointingTo"],
        }
    }
}

/// The metrics to compute of one property.
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcAggregation<'a> {
    /// The property.
    pub property: &'a str,
    /// Its kind.
    pub kind: GrpcPropKind,
    /// The metrics, by their GraphQL names (`mean`, `topOccurrences`,
    /// `totalTrue`, ...); empty for all of its kind's.
    pub metrics: &'a [&'a str],
    /// For text: how many top occurrences; 0 for Weaviate's default.
    pub top_occurrences_limit: u32,
}

/// An aggregation over gRPC: the object count and the metrics of
/// properties, of all objects or of each group.
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcAggregate<'a> {
    /// The collection (class).
    pub collection: &'a str,
    /// The tenant; empty for none.
    pub tenant: &'a str,
    /// The properties' metrics.
    pub aggregations: &'a [GrpcAggregation<'a>],
    /// Groups by this property; empty for one group of all.
    pub group_by: &'a str,
    /// A filter.
    pub filter: Option<&'a Where<'a>>,
    /// Aggregates the objects nearest a vector only (at most one of these
    /// three), with `object_limit`.
    pub near_vector: Option<NearVector<'a>>,
    /// The objects nearest an object.
    pub near_object: Option<NearObject<'a>>,
    /// The objects a hybrid search finds.
    pub hybrid: Option<Hybrid<'a>>,
    /// How many objects a search aggregates; 0 for all.
    pub object_limit: u32,
    /// How many groups at most; 0 for all.
    pub limit: u32,
}

impl GrpcAggregate<'_> {
    pub(crate) fn write(&self, r: &mut Vec<u8>) -> Result<()> {
        if self.collection.is_empty() {
            return Err(Error::Usage("an aggregation needs its collection"));
        }
        let searches = [self.near_vector.is_some(), self.near_object.is_some(), self.hybrid.is_some()];
        if searches.iter().filter(|s| **s).count() > 1 {
            return Err(Error::Usage("an aggregation takes one of near_vector, near_object and hybrid"));
        }
        proto::bytes(r, 1, self.collection.as_bytes());
        if !self.tenant.is_empty() {
            proto::bytes(r, 10, self.tenant.as_bytes());
        }
        proto::boolean(r, 20, true);
        for a in self.aggregations {
            proto::message(r, 21, |b| {
                proto::bytes(b, 1, a.property.as_bytes());
                proto::message(b, a.kind.field(), |b| {
                    let names = if a.metrics.is_empty() { a.kind.all() } else { a.metrics };
                    for m in names {
                        let f = a.kind.metric(m, true).ok_or(Error::Usage("a metric its property's kind has not"))?;
                        proto::boolean(b, f, true);
                    }
                    if a.kind == GrpcPropKind::Text && a.top_occurrences_limit > 0 {
                        proto::uint(b, 4, u64::from(a.top_occurrences_limit));
                    }
                    Ok(())
                })
            })?;
        }
        if self.object_limit > 0 {
            proto::uint(r, 30, u64::from(self.object_limit));
        }
        if !self.group_by.is_empty() {
            proto::message(r, 31, |b| {
                proto::bytes(b, 1, self.collection.as_bytes());
                proto::bytes(b, 2, self.group_by.as_bytes());
                Ok(())
            })?;
        }
        if self.limit > 0 {
            proto::uint(r, 32, u64::from(self.limit));
        }
        if let Some(f) = self.filter {
            write_filter(r, 40, f, 0)?;
        }
        if let Some(h) = &self.hybrid {
            write_hybrid(r, 41, h)?;
        }
        if let Some(n) = &self.near_vector {
            write_near_vector(r, 42, n)?;
        }
        if let Some(n) = &self.near_object {
            write_near_object(r, 43, n)?;
        }
        Ok(())
    }
}

/// An aggregation's answer: one group of all objects, or one a value of
/// the property grouped by, each read where it lies.
#[derive(Debug)]
pub struct GrpcGroups<'a> {
    /// The single result, until taken.
    single: Option<&'a [u8]>,
    /// The grouped results.
    groups: Fields<'a>,
    took: f32,
}

impl<'a> GrpcGroups<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Result<Self> {
        let (mut single, mut groups, mut took) = (None, Fields::new(&[]), 0.0);
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => took = v.f32()?,
                2 => single = Some(v.bytes()?),
                3 => groups = Fields::new(v.bytes()?),
                _ => {}
            }
        }
        Ok(GrpcGroups { single, groups, took })
    }

    /// How long the server took, in seconds.
    pub fn took(&self) -> f32 {
        self.took
    }

    /// The next group.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<GrpcGroup<'a>>> {
        if let Some(b) = self.single.take() {
            return Ok(Some(GrpcGroup { b }));
        }
        while let Some((n, v)) = self.groups.next()? {
            if n == 1 {
                return Ok(Some(GrpcGroup { b: v.bytes()? }));
            }
        }
        Ok(None)
    }
}

/// One group of an aggregation.
#[derive(Clone, Copy, Debug)]
pub struct GrpcGroup<'a> {
    b: &'a [u8],
}

impl<'a> GrpcGroup<'a> {
    /// How many objects the group has.
    pub fn count(&self) -> Result<Option<i64>> {
        Fields::new(self.b).find(1)?.map(Val::i64).transpose()
    }

    /// The value the group is of, for a grouped aggregation: `Text`,
    /// `Int`, `Bool` or `Number`, or `Other` holding the encoded message of
    /// an array or coordinates.
    pub fn grouped_by(&self) -> Result<Option<GrpcValue<'a>>> {
        let Some(g) = Fields::new(self.b).find(3)? else { return Ok(None) };
        let mut f = Fields::new(g.bytes()?);
        while let Some((n, v)) = f.next()? {
            return Ok(Some(match n {
                2 => GrpcValue::Text(v.str()?),
                3 => GrpcValue::Int(v.i64()?),
                4 => GrpcValue::Bool(v.boolean()?),
                5 => GrpcValue::Number(v.f64()?),
                6..=10 => GrpcValue::Other(v.bytes()?),
                _ => continue,
            }));
        }
        Ok(Some(GrpcValue::Null))
    }

    /// The metrics of `property`, if the group has them.
    pub fn metrics(&self, property: &str) -> Result<Option<GrpcMetrics<'a>>> {
        let Some(aggs) = Fields::new(self.b).find(2)? else { return Ok(None) };
        let mut f = Fields::new(aggs.bytes()?);
        while let Some((n, v)) = f.next()? {
            if n != 1 {
                continue;
            }
            let (mut name, mut kind, mut body) = ("", None, &[][..]);
            let mut a = Fields::new(v.bytes()?);
            while let Some((k, x)) = a.next()? {
                match k {
                    1 => name = x.str()?,
                    2..=7 => {
                        kind = Some(match k {
                            2 => GrpcPropKind::Int,
                            3 => GrpcPropKind::Number,
                            4 => GrpcPropKind::Text,
                            5 => GrpcPropKind::Boolean,
                            6 => GrpcPropKind::Date,
                            _ => GrpcPropKind::Reference,
                        });
                        body = x.bytes()?;
                    }
                    _ => {}
                }
            }
            if name == property {
                return Ok(kind.map(|kind| GrpcMetrics { kind, b: body }));
            }
        }
        Ok(None)
    }
}

/// One property's metrics in a group.
#[derive(Clone, Copy, Debug)]
pub struct GrpcMetrics<'a> {
    kind: GrpcPropKind,
    b: &'a [u8],
}

impl<'a> GrpcMetrics<'a> {
    /// The property's kind.
    pub fn kind(&self) -> GrpcPropKind {
        self.kind
    }

    fn field(&self, name: &str) -> Result<Option<Val<'a>>> {
        let Some(f) = self.kind.metric(name, false) else {
            return Err(Error::Usage("a metric its property's kind has not"));
        };
        Fields::new(self.b).find(f)
    }

    /// A metric that is a number: `mean`, `median`, `sum`, `mode`,
    /// `maximum`, `minimum`, `count`, `totalTrue`, `percentageTrue` and so
    /// on, as a float whatever the kind; `None` if the server sent none.
    pub fn number(&self, name: &str) -> Result<Option<f64>> {
        let Some(v) = self.field(name)? else { return Ok(None) };
        let int = match (self.kind, name) {
            (_, "count") => true,
            (GrpcPropKind::Int, "mode" | "maximum" | "minimum" | "sum") => true,
            (GrpcPropKind::Boolean, "totalTrue" | "totalFalse") => true,
            (GrpcPropKind::Number | GrpcPropKind::Int | GrpcPropKind::Boolean, _) => false,
            _ => return Err(Error::Usage("a metric that is not a number")),
        };
        Ok(Some(if int { v.i64()? as f64 } else { v.f64()? }))
    }

    /// A metric that is an integer: `count`, and an `int` property's
    /// `sum`, `mode`, `maximum`, `minimum`, a boolean's `totalTrue` and
    /// `totalFalse`.
    pub fn int(&self, name: &str) -> Result<Option<i64>> {
        let int = matches!(
            (self.kind, name),
            (_, "count")
                | (GrpcPropKind::Int, "mode" | "maximum" | "minimum" | "sum")
                | (GrpcPropKind::Boolean, "totalTrue" | "totalFalse")
        );
        if !int {
            return Err(Error::Usage("a metric that is not an integer"));
        }
        self.field(name)?.map(Val::i64).transpose()
    }

    /// A metric that is text: `type`, and a date's `median`, `mode`,
    /// `maximum` and `minimum` (RFC 3339).
    pub fn text(&self, name: &str) -> Result<Option<&'a str>> {
        if !(name == "type" || self.kind == GrpcPropKind::Date) {
            return Err(Error::Usage("a metric that is not text"));
        }
        self.field(name)?.map(Val::str).transpose()
    }

    /// A text property's top occurrences: each value and how often it
    /// occurs, most first.
    pub fn top_occurrences(&self) -> Result<GrpcOccurrences<'a>> {
        if self.kind != GrpcPropKind::Text {
            return Err(Error::Usage("top occurrences of a property that is not text"));
        }
        let b = match self.field("topOccurrences")? {
            Some(v) => v.bytes()?,
            None => &[],
        };
        Ok(GrpcOccurrences { f: Fields::new(b) })
    }

    /// A reference's collections it points to.
    pub fn pointing_to(&self) -> Result<GrpcNames<'a>> {
        if self.kind != GrpcPropKind::Reference {
            return Err(Error::Usage("pointing_to of a property that is not a reference"));
        }
        Ok(GrpcNames { f: Fields::new(self.b) })
    }
}

/// A text property's top occurrences.
#[derive(Debug)]
pub struct GrpcOccurrences<'a> {
    f: Fields<'a>,
}

impl<'a> GrpcOccurrences<'a> {
    /// The next value and how often it occurs.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(&'a str, i64)>> {
        while let Some((n, v)) = self.f.next()? {
            if n != 1 {
                continue;
            }
            let (mut value, mut occurs) = ("", 0);
            let mut o = Fields::new(v.bytes()?);
            while let Some((k, x)) = o.next()? {
                match k {
                    1 => value = x.str()?,
                    2 => occurs = x.i64()?,
                    _ => {}
                }
            }
            return Ok(Some((value, occurs)));
        }
        Ok(None)
    }
}

/// Collection names a reference points to.
#[derive(Debug)]
pub struct GrpcNames<'a> {
    f: Fields<'a>,
}

impl<'a> GrpcNames<'a> {
    /// The next name.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<&'a str>> {
        while let Some((n, v)) = self.f.next()? {
            if n == 2 {
                return Ok(Some(v.str()?));
            }
        }
        Ok(None)
    }
}

/// A reference from one object's property to another object, for
/// [`batch_references`](crate::GrpcConn::batch_references).
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcReference<'a> {
    /// The collection of the object the reference is from.
    pub from_collection: &'a str,
    /// That object's id.
    pub from_uuid: &'a str,
    /// The reference property.
    pub property: &'a str,
    /// The collection of the object it points to; empty when the property
    /// points to one collection only.
    pub to_collection: &'a str,
    /// That object's id.
    pub to_uuid: &'a str,
    /// The tenant; empty for none.
    pub tenant: &'a str,
}

/// Writes a `BatchReferencesRequest`.
pub(crate) fn write_references(r: &mut Vec<u8>, refs: &[GrpcReference<'_>]) -> Result<()> {
    if refs.is_empty() {
        return Err(Error::Usage("an empty batch"));
    }
    for x in refs {
        if x.from_collection.is_empty() || x.from_uuid.is_empty() || x.property.is_empty() || x.to_uuid.is_empty() {
            return Err(Error::Usage("a reference needs its collection, ids and property"));
        }
        proto::message(r, 1, |b| {
            proto::bytes(b, 1, x.property.as_bytes());
            proto::bytes(b, 2, x.from_collection.as_bytes());
            proto::bytes(b, 3, x.from_uuid.as_bytes());
            if !x.to_collection.is_empty() {
                proto::bytes(b, 4, x.to_collection.as_bytes());
            }
            proto::bytes(b, 5, x.to_uuid.as_bytes());
            if !x.tenant.is_empty() {
                proto::bytes(b, 6, x.tenant.as_bytes());
            }
            Ok(())
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reply_read_in_place() {
        // took 0.5; grouped: one group of 3 objects, grouped by "a", with
        // an int property's metrics and a text property's top occurrences.
        let mut ints = Vec::new();
        proto::int(&mut ints, 1, 3);
        proto::double(&mut ints, 3, 2.5);
        proto::int(&mut ints, 8, 7);
        let mut text = Vec::new();
        proto::message(&mut text, 3, |b| {
            proto::message(b, 1, |b| {
                proto::bytes(b, 1, b"x");
                proto::int(b, 2, 2);
                Ok(())
            })
        })
        .unwrap();
        let mut group = Vec::new();
        proto::int(&mut group, 1, 3);
        proto::message(&mut group, 2, |b| {
            proto::message(b, 1, |b| {
                proto::bytes(b, 1, b"n");
                proto::bytes(b, 2, &ints);
                Ok(())
            })?;
            proto::message(b, 1, |b| {
                proto::bytes(b, 1, b"t");
                proto::bytes(b, 4, &text);
                Ok(())
            })
        })
        .unwrap();
        proto::message(&mut group, 3, |b| {
            proto::bytes(b, 1, b"city");
            proto::bytes(b, 2, b"a");
            Ok(())
        })
        .unwrap();
        let mut reply = Vec::new();
        proto::float(&mut reply, 1, 0.5);
        proto::message(&mut reply, 3, |b| {
            proto::bytes(b, 1, &group);
            Ok(())
        })
        .unwrap();
        let mut g = GrpcGroups::new(&reply).unwrap();
        assert_eq!(g.took(), 0.5);
        let one = g.next().unwrap().unwrap();
        assert!(g.next().unwrap().is_none());
        assert_eq!(one.count().unwrap(), Some(3));
        assert_eq!(one.grouped_by().unwrap(), Some(GrpcValue::Text("a")));
        let n = one.metrics("n").unwrap().unwrap();
        assert_eq!(
            (n.int("count").unwrap(), n.number("mean").unwrap(), n.int("sum").unwrap()),
            (Some(3), Some(2.5), Some(7))
        );
        assert_eq!(n.number("median").unwrap(), None);
        assert!(n.text("median").is_err() && n.int("mean").is_err() && n.number("totalTrue").is_err());
        let t = one.metrics("t").unwrap().unwrap();
        let mut top = t.top_occurrences().unwrap();
        assert_eq!(top.next().unwrap(), Some(("x", 2)));
        assert_eq!(top.next().unwrap(), None);
        assert!(one.metrics("none").unwrap().is_none());
        // Any byte changed: an error or an answer, never a panic.
        let mut seed = 9u64;
        for _ in 0..20000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let mut b = reply.clone();
            let i = (seed % b.len() as u64) as usize;
            b[i] = (seed >> 32) as u8;
            let Ok(mut g) = GrpcGroups::new(&b) else { continue };
            while let Ok(Some(x)) = g.next() {
                let _ = (x.count(), x.grouped_by());
                for p in ["n", "t"] {
                    if let Ok(Some(m)) = x.metrics(p) {
                        let _ = (m.number("mean"), m.int("count"), m.text("type"));
                        if let Ok(mut o) = m.top_occurrences() {
                            while let Ok(Some(_)) = o.next() {}
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn requests() {
        let a = [GrpcAggregation { property: "n", kind: GrpcPropKind::Text, metrics: &["mean"], ..Default::default() }];
        let req = GrpcAggregate { collection: "C", aggregations: &a, ..Default::default() };
        assert!(req.write(&mut Vec::new()).is_err());
        assert!(GrpcAggregate::default().write(&mut Vec::new()).is_err());
        let v = [1.0f32];
        let two = GrpcAggregate {
            collection: "C",
            near_vector: Some(NearVector { vector: &v, ..Default::default() }),
            near_object: Some(NearObject { id: "x", ..Default::default() }),
            ..Default::default()
        };
        assert!(two.write(&mut Vec::new()).is_err());
        assert!(write_references(&mut Vec::new(), &[]).is_err());
        assert!(
            write_references(&mut Vec::new(), &[GrpcReference { from_collection: "A", ..Default::default() }]).is_err()
        );
    }
}
