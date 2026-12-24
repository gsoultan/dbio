//! Filters on payloads and ids, written as Qdrant's `Filter` message.

use crate::error::{Error, Result};
use crate::point::PointId;
use crate::proto;

/// How deep filters may nest.
const MAX_DEPTH: usize = 32;

/// Selects points: every `must` condition holds, at least one `should`
/// does (if there are any), and no `must_not` does. Borrowed, so building
/// one allocates nothing.
///
/// ```
/// use dbio_qdrant::{Condition, Filter, Range};
///
/// let must = [Condition::keyword("city", "London"), Condition::range("price", Range { lt: Some(100.0), ..Default::default() })];
/// let filter = Filter { must: &must, ..Default::default() };
/// # let _ = filter;
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct Filter<'a> {
    /// Conditions that must all hold.
    pub must: &'a [Condition<'a>],
    /// Conditions of which one must hold, if there are any.
    pub should: &'a [Condition<'a>],
    /// Conditions none of which may hold.
    pub must_not: &'a [Condition<'a>],
}

/// One test of a [`Filter`].
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Condition<'a> {
    /// The payload field (a key, or a path such as `country.city`) matches.
    Match(&'a str, Match<'a>),
    /// The number in the payload field is within the range.
    Range(&'a str, Range),
    /// The point has one of these ids.
    HasId(&'a [PointId<'a>]),
    /// The payload field is missing, null or an empty list.
    IsEmpty(&'a str),
    /// The payload field is null.
    IsNull(&'a str),
    /// A filter within the filter, for an OR of ANDs and the like.
    Filter(&'a Filter<'a>),
    /// Some object of the array in the payload field matches the filter as
    /// a whole.
    Nested(&'a str, &'a Filter<'a>),
}

/// What a payload field is matched against.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Match<'a> {
    /// A keyword, exactly.
    Keyword(&'a str),
    /// An integer.
    Int(i64),
    /// A boolean.
    Bool(bool),
    /// Text, by the field's full-text index.
    Text(&'a str),
    /// Any of these keywords.
    AnyKeyword(&'a [&'a str]),
    /// Any of these integers.
    AnyInt(&'a [i64]),
    /// None of these keywords.
    ExceptKeyword(&'a [&'a str]),
    /// None of these integers.
    ExceptInt(&'a [i64]),
}

/// A range of numbers; a bound left `None` is open.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Range {
    /// Greater than.
    pub gt: Option<f64>,
    /// Greater than or equal to.
    pub gte: Option<f64>,
    /// Less than.
    pub lt: Option<f64>,
    /// Less than or equal to.
    pub lte: Option<f64>,
}

impl<'a> Condition<'a> {
    /// The payload field equals the keyword.
    pub fn keyword(key: &'a str, v: &'a str) -> Self {
        Condition::Match(key, Match::Keyword(v))
    }

    /// The payload field equals the integer.
    pub fn int(key: &'a str, v: i64) -> Self {
        Condition::Match(key, Match::Int(v))
    }

    /// The payload field equals the boolean.
    pub fn boolean(key: &'a str, v: bool) -> Self {
        Condition::Match(key, Match::Bool(v))
    }

    /// The text in the payload field contains the text, by its full-text
    /// index.
    pub fn text(key: &'a str, v: &'a str) -> Self {
        Condition::Match(key, Match::Text(v))
    }

    /// The number in the payload field is within the range.
    pub fn range(key: &'a str, r: Range) -> Self {
        Condition::Range(key, r)
    }

    fn write(&self, b: &mut Vec<u8>, depth: usize) -> Result<()> {
        match *self {
            Condition::Match(key, m) => proto::message(b, 1, |b| {
                proto::bytes(b, 1, key.as_bytes());
                proto::message(b, 2, |b| {
                    match m {
                        Match::Keyword(s) => proto::bytes(b, 1, s.as_bytes()),
                        Match::Int(i) => proto::int(b, 2, i),
                        Match::Bool(x) => proto::boolean(b, 3, x),
                        Match::Text(s) => proto::bytes(b, 4, s.as_bytes()),
                        Match::AnyKeyword(v) => keywords(b, 5, v)?,
                        Match::AnyInt(v) => ints(b, 6, v)?,
                        Match::ExceptInt(v) => ints(b, 7, v)?,
                        Match::ExceptKeyword(v) => keywords(b, 8, v)?,
                    }
                    Ok(())
                })
            }),
            Condition::Range(key, r) => proto::message(b, 1, |b| {
                proto::bytes(b, 1, key.as_bytes());
                proto::message(b, 3, |b| {
                    for (n, v) in [(1, r.lt), (2, r.gt), (3, r.gte), (4, r.lte)] {
                        if let Some(v) = v {
                            proto::double(b, n, v);
                        }
                    }
                    Ok(())
                })
            }),
            Condition::IsEmpty(key) => proto::message(b, 2, |b| {
                proto::bytes(b, 1, key.as_bytes());
                Ok(())
            }),
            Condition::HasId(ids) => proto::message(b, 3, |b| {
                for id in ids {
                    id.write(b, 1)?;
                }
                Ok(())
            }),
            Condition::Filter(f) => proto::message(b, 4, |b| f.write_fields(b, depth + 1)),
            Condition::IsNull(key) => proto::message(b, 5, |b| {
                proto::bytes(b, 1, key.as_bytes());
                Ok(())
            }),
            Condition::Nested(key, f) => proto::message(b, 6, |b| {
                proto::bytes(b, 1, key.as_bytes());
                proto::message(b, 2, |b| f.write_fields(b, depth + 1))
            }),
        }
    }
}

fn keywords(b: &mut Vec<u8>, field: u32, v: &[&str]) -> Result<()> {
    proto::message(b, field, |b| {
        for s in v {
            proto::bytes(b, 1, s.as_bytes());
        }
        Ok(())
    })
}

fn ints(b: &mut Vec<u8>, field: u32, v: &[i64]) -> Result<()> {
    proto::message(b, field, |b| {
        proto::varints(b, 1, v.iter().map(|&i| i as u64));
        Ok(())
    })
}

impl Filter<'_> {
    pub(crate) fn write_fields(&self, b: &mut Vec<u8>, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Usage("a filter nested more than 32 deep"));
        }
        for (n, conds) in [(1, self.should), (2, self.must), (3, self.must_not)] {
            for c in conds {
                proto::message(b, n, |b| c.write(b, depth))?;
            }
        }
        Ok(())
    }

    /// Writes the filter as field `field`.
    pub(crate) fn write(&self, b: &mut Vec<u8>, field: u32) -> Result<()> {
        proto::message(b, field, |b| self.write_fields(b, 0))
    }
}

/// Writes `filter` as field `field`, if there is one.
pub(crate) fn write_opt(b: &mut Vec<u8>, field: u32, filter: Option<&Filter<'_>>) -> Result<()> {
    filter.map_or(Ok(()), |f| f.write(b, field))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::Fields;

    #[test]
    fn written() {
        let inner = [Condition::int("n", 3)];
        let sub = Filter { should: &inner, ..Default::default() };
        let must = [
            Condition::keyword("city", "London"),
            Condition::range("price", Range { lt: Some(10.0), ..Default::default() }),
            Condition::Filter(&sub),
            Condition::Match("tags", Match::AnyInt(&[1, -1])),
        ];
        let f = Filter { must: &must, ..Default::default() };
        let mut b = Vec::new();
        f.write(&mut b, 3).unwrap();
        let body = Fields::new(&b).find(3).unwrap().unwrap().bytes().unwrap();
        let mut fields = Fields::new(body);
        let mut n = 0;
        while let Some((num, _)) = fields.next().unwrap() {
            assert_eq!(num, 2);
            n += 1;
        }
        assert_eq!(n, 4);
    }
}
