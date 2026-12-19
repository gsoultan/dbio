//! Filters: Weaviate's `where`, written as REST's JSON or as a GraphQL
//! input object from one tree, with names checked and values quoted, so no
//! value can change the query.

use crate::error::{Error, Result};
use crate::value::{json_float, json_string};

/// How deeply `And` and `Or` may nest.
const MAX_DEPTH: u32 = 32;

/// A comparison's operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    /// `Equal`.
    Equal,
    /// `NotEqual`.
    NotEqual,
    /// `GreaterThan`.
    GreaterThan,
    /// `GreaterThanEqual`.
    GreaterThanEqual,
    /// `LessThan`.
    LessThan,
    /// `LessThanEqual`.
    LessThanEqual,
    /// `Like`: `?` is one character, `*` any.
    Like,
    /// `ContainsAny`: an array property holding any of the values.
    ContainsAny,
    /// `ContainsAll`: an array property holding all of them.
    ContainsAll,
    /// `IsNull`, with a boolean: whether the property is null. The class
    /// needs `indexNullState`.
    IsNull,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::Equal => "Equal",
            Op::NotEqual => "NotEqual",
            Op::GreaterThan => "GreaterThan",
            Op::GreaterThanEqual => "GreaterThanEqual",
            Op::LessThan => "LessThan",
            Op::LessThanEqual => "LessThanEqual",
            Op::Like => "Like",
            Op::ContainsAny => "ContainsAny",
            Op::ContainsAll => "ContainsAll",
            Op::IsNull => "IsNull",
        }
    }
}

/// A value to compare with, typed as Weaviate types it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FilterValue<'a> {
    /// `valueText`.
    Text(&'a str),
    /// `valueBoolean`.
    Bool(bool),
    /// `valueInt`.
    Int(i64),
    /// `valueNumber`.
    Number(f64),
    /// `valueDate`: an RFC 3339 time, such as `2024-01-02T03:04:05Z`.
    Date(&'a str),
    /// `valueTextArray`.
    TextArray(&'a [&'a str]),
    /// `valueIntArray`.
    IntArray(&'a [i64]),
    /// `valueNumberArray`.
    NumberArray(&'a [f64]),
    /// `valueBooleanArray`.
    BoolArray(&'a [bool]),
}

impl FilterValue<'_> {
    /// The key REST gives the value; GraphQL's is the same without `Array`.
    fn key(&self) -> &'static str {
        match self {
            FilterValue::Text(_) => "valueText",
            FilterValue::Bool(_) => "valueBoolean",
            FilterValue::Int(_) => "valueInt",
            FilterValue::Number(_) => "valueNumber",
            FilterValue::Date(_) => "valueDate",
            FilterValue::TextArray(_) => "valueTextArray",
            FilterValue::IntArray(_) => "valueIntArray",
            FilterValue::NumberArray(_) => "valueNumberArray",
            FilterValue::BoolArray(_) => "valueBooleanArray",
        }
    }

    /// Writes the value as JSON, which GraphQL reads the same.
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        fn list<T: Copy>(out: &mut Vec<u8>, v: &[T], mut f: impl FnMut(&mut Vec<u8>, T) -> Result<()>) -> Result<()> {
            out.push(b'[');
            for (i, x) in v.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                f(out, *x)?;
            }
            out.push(b']');
            Ok(())
        }
        match *self {
            FilterValue::Text(s) | FilterValue::Date(s) => json_string(out, s),
            FilterValue::Bool(b) => out.extend_from_slice(if b { b"true" } else { b"false" }),
            FilterValue::Int(n) => crate::http::put_i64(out, n),
            FilterValue::Number(f) => json_float(out, f)?,
            FilterValue::TextArray(v) => list(out, v, |o, s| {
                json_string(o, s);
                Ok(())
            })?,
            FilterValue::IntArray(v) => list(out, v, |o, n| {
                crate::http::put_i64(o, n);
                Ok(())
            })?,
            FilterValue::NumberArray(v) => list(out, v, json_float)?,
            FilterValue::BoolArray(v) => list(out, v, |o, b| {
                o.extend_from_slice(if b { b"true" } else { b"false" });
                Ok(())
            })?,
        }
        Ok(())
    }
}

macro_rules! from_value {
    ($($t:ty => $v:ident $(as $c:ty)?),+) => {
        $(impl<'a> From<$t> for FilterValue<'a> {
            #[inline]
            fn from(v: $t) -> Self {
                FilterValue::$v(v $(as $c)?)
            }
        })+
    };
}
from_value!(
    &'a str => Text, bool => Bool, i64 => Int, i32 => Int as i64, u32 => Int as i64, f64 => Number,
    f32 => Number as f64, &'a [&'a str] => TextArray, &'a [i64] => IntArray, &'a [f64] => NumberArray,
    &'a [bool] => BoolArray
);

impl<'a> From<&'a String> for FilterValue<'a> {
    #[inline]
    fn from(v: &'a String) -> Self {
        FilterValue::Text(v)
    }
}

/// A filter: a comparison on a property's path, or filters joined by `And`
/// or `Or`.
///
/// ```
/// use dbio_weaviate::Where;
///
/// let recent = [Where::gte(&["year"], 2020), Where::like(&["title"], "Rust*")];
/// let filter = Where::And(&recent);
/// # let _ = filter;
/// ```
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Where<'a> {
    /// A comparison of the property at `path` (one name, or a reference's
    /// path) with `value`.
    Compare {
        /// The operator.
        op: Op,
        /// The property's path.
        path: &'a [&'a str],
        /// The value.
        value: FilterValue<'a>,
    },
    /// What every filter matches.
    And(&'a [Where<'a>]),
    /// What any filter matches.
    Or(&'a [Where<'a>]),
}

macro_rules! ops {
    ($($f:ident $op:ident $doc:literal),+) => {
        $(#[doc = $doc]
        #[inline]
        pub fn $f(path: &'a [&'a str], value: impl Into<FilterValue<'a>>) -> Self {
            Where::Compare { op: Op::$op, path, value: value.into() }
        })+
    };
}

impl<'a> Where<'a> {
    ops!(
        eq Equal "The property equals the value.",
        ne NotEqual "The property differs from the value.",
        gt GreaterThan "The property is greater than the value.",
        gte GreaterThanEqual "The property is at least the value.",
        lt LessThan "The property is less than the value.",
        lte LessThanEqual "The property is at most the value.",
        like Like "The text property matches a pattern: `?` is one character, `*` any.",
        contains_any ContainsAny "The array property holds any of the values.",
        contains_all ContainsAll "The array property holds all of the values."
    );

    /// The property is null (`true`) or not (`false`).
    #[inline]
    pub fn is_null(path: &'a [&'a str], null: bool) -> Self {
        Where::Compare { op: Op::IsNull, path, value: FilterValue::Bool(null) }
    }

    fn check(&self, depth: u32) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::Usage("the filter nests too deeply"));
        }
        match self {
            Where::Compare { path, .. } => {
                if path.is_empty() || path.iter().any(|p| !name_ok(p)) {
                    return Err(Error::Usage("a filter's path is empty or holds an invalid name"));
                }
                Ok(())
            }
            Where::And(w) | Where::Or(w) => {
                if w.is_empty() {
                    return Err(Error::Usage("And or Or with no filters"));
                }
                w.iter().try_for_each(|w| w.check(depth + 1))
            }
        }
    }

    /// Writes the filter as REST's JSON (`graphql` false) or as a GraphQL
    /// input object, whose keys and operator are bare.
    pub(crate) fn write(&self, out: &mut Vec<u8>, graphql: bool) -> Result<()> {
        self.check(0)?;
        self.write_unchecked(out, graphql)
    }

    fn write_unchecked(&self, out: &mut Vec<u8>, graphql: bool) -> Result<()> {
        let key = |out: &mut Vec<u8>, k: &str| {
            if graphql {
                out.extend_from_slice(k.as_bytes());
            } else {
                json_string(out, k);
            }
            out.push(b':');
        };
        out.push(b'{');
        key(out, "operator");
        let (op, operands) = match self {
            Where::Compare { op, .. } => (op.name(), None),
            Where::And(w) => ("And", Some(w)),
            Where::Or(w) => ("Or", Some(w)),
        };
        if graphql {
            out.extend_from_slice(op.as_bytes());
        } else {
            json_string(out, op);
        }
        match (self, operands) {
            (_, Some(ws)) => {
                out.push(b',');
                key(out, "operands");
                out.push(b'[');
                for (i, w) in ws.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    w.write_unchecked(out, graphql)?;
                }
                out.push(b']');
            }
            (Where::Compare { path, value, .. }, None) => {
                out.push(b',');
                key(out, "path");
                out.push(b'[');
                for (i, p) in path.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    json_string(out, p);
                }
                out.extend_from_slice(b"],");
                let k = value.key();
                key(out, if graphql { k.strip_suffix("Array").unwrap_or(k) } else { k });
                value.write(out)?;
            }
            _ => {}
        }
        out.push(b'}');
        Ok(())
    }
}

/// Whether `s` is a valid class or property name, which goes into paths and
/// GraphQL bare: a letter or underscore, then letters, digits and
/// underscores.
pub(crate) fn name_ok(s: &str) -> bool {
    let mut b = s.bytes();
    b.next().is_some_and(|c| c == b'_' || c.is_ascii_alphabetic()) && b.all(|c| c == b'_' || c.is_ascii_alphanumeric())
}

/// Checks a class or property name.
pub(crate) fn check_name(s: &str) -> Result<()> {
    if name_ok(s) { Ok(()) } else { Err(Error::Usage("an invalid class or property name")) }
}

/// Checks an object id, a UUID, which goes into paths.
pub(crate) fn check_uuid(id: &str) -> Result<()> {
    let ok = id.len() == 36
        && id.bytes().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => c == b'-',
            _ => c.is_ascii_hexdigit(),
        });
    if ok { Ok(()) } else { Err(Error::Usage("an object id that is not a UUID")) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters() {
        let kids = [Where::gte(&["year"], 2020), Where::contains_any(&["tags"], &["a\"b", "c"][..])];
        let either = [Where::And(&kids), Where::is_null(&["x"], true)];
        let w = Where::Or(&either);
        let mut out = Vec::new();
        w.write(&mut out, false).unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            r#"{"operator":"Or","operands":[{"operator":"And","operands":[{"operator":"GreaterThanEqual","path":["year"],"valueInt":2020},{"operator":"ContainsAny","path":["tags"],"valueTextArray":["a\"b","c"]}]},{"operator":"IsNull","path":["x"],"valueBoolean":true}]}"#
        );
        out.clear();
        w.write(&mut out, true).unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            r#"{operator:Or,operands:[{operator:And,operands:[{operator:GreaterThanEqual,path:["year"],valueInt:2020},{operator:ContainsAny,path:["tags"],valueText:["a\"b","c"]}]},{operator:IsNull,path:["x"],valueBoolean:true}]}"#
        );
        for bad in [Where::And(&[]), Where::eq(&[], 1), Where::eq(&["a b"], 1), Where::eq(&["x"], f64::NAN)] {
            assert!(bad.write(&mut out, true).is_err(), "{bad:?}");
        }
        assert!(name_ok("_a1") && !name_ok("1a") && !name_ok("") && !name_ok("a-b"));
        assert!(check_uuid("00000000-0000-0000-0000-00000000000a").is_ok());
        assert!(check_uuid("00000000-0000-0000-0000-00000000000").is_err());
        assert!(check_uuid("00000000/0000-0000-0000-000000000000").is_err());
    }
}
