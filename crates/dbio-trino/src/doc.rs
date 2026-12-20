//! A typed reader for the JSON of `array`, `map` and `row` cells: it reads
//! in place, allocating only to unescape a string that has escapes.

use crate::json;
use std::borrow::Cow;

/// A JSON value, read where it lies: an `array`, `map` or `row` cell
/// (`row.get::<Json, _>(i)`), or [`Json::new`] on any JSON text. Trino
/// writes an `array` as a JSON array, a `map` as an object whose keys are
/// the keys' text, and a `row` as an array of its fields in order; `decimal`
/// values inside them are strings, and dates and times their text. Asking
/// for a member or an element walks the text from the start of this value;
/// a value that is not what is asked for, or broken JSON, gives `None`.
///
/// ```
/// use dbio_trino::Json;
///
/// // map(varchar, array(row(a integer, b varchar)))
/// let cell = Json::new(r#"{"k":[[1,"x"],[2,"y"]]}"#);
/// assert_eq!(cell.path("k.1.0").and_then(|v| v.as_i64()), Some(2));
/// assert_eq!(cell.get("k").map(|a| a.iter().count()), Some(2));
/// assert_eq!(cell.path("k.0.1").and_then(|v| v.as_str()).as_deref(), Some("x"));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Json<'a> {
    text: &'a str,
}

impl<'a> Json<'a> {
    /// The value `text` holds, white space around it ignored.
    pub fn new(text: &'a str) -> Json<'a> {
        Json { text: text.trim_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r')) }
    }

    /// The value's JSON text.
    pub fn raw(&self) -> &'a str {
        self.text
    }

    fn b(&self) -> &'a [u8] {
        self.text.as_bytes()
    }

    fn sub(&self, s: usize, e: usize) -> Option<Json<'a>> {
        self.text.get(s..e).map(|text| Json { text })
    }

    /// Whether it is `null`; an empty text counts as one.
    pub fn is_null(&self) -> bool {
        self.text.is_empty() || self.text == "null"
    }

    /// Whether it is an object.
    pub fn is_object(&self) -> bool {
        self.text.starts_with('{')
    }

    /// Whether it is an array.
    pub fn is_array(&self) -> bool {
        self.text.starts_with('[')
    }

    /// The member `key` of an object.
    pub fn get(&self, key: &str) -> Option<Json<'a>> {
        let b = self.b();
        let mut found = None;
        json::object(b, 0, |k, s, e| {
            if found.is_none() && key_is(k, key) {
                found = Some((s, e));
            }
            Ok(())
        })
        .ok()?;
        found.and_then(|(s, e)| self.sub(s, e))
    }

    /// The `i`th element of an array.
    pub fn at(&self, i: usize) -> Option<Json<'a>> {
        let b = self.b();
        let (mut n, mut found) = (0, None);
        json::array(b, 0, |s, e| {
            if n == i {
                found = Some((s, e));
            }
            n += 1;
            Ok(())
        })
        .ok()?;
        found.and_then(|(s, e)| self.sub(s, e))
    }

    /// The value at a path of members and indices separated by dots, such
    /// as `author.name` or `tags.0`.
    pub fn path(&self, path: &str) -> Option<Json<'a>> {
        let mut v = *self;
        for step in path.split('.') {
            v = if v.is_array() { v.at(step.parse().ok()?)? } else { v.get(step)? };
        }
        Some(v)
    }

    /// A string's text: borrowed, or unescaped if it has escapes.
    pub fn as_str(&self) -> Option<Cow<'a, str>> {
        let b = self.b();
        if b.first() != Some(&b'"') {
            return None;
        }
        let (end, escaped) = json::string_end(b, 0).ok()?;
        if end != b.len() {
            return None;
        }
        let inner = self.text.get(1..end - 1)?;
        if !escaped {
            return Some(Cow::Borrowed(inner));
        }
        let mut out = Vec::with_capacity(inner.len());
        json::unescape(inner.as_bytes(), &mut out).ok()?;
        String::from_utf8(out).ok().map(Cow::Owned)
    }

    /// An integer, if the value is a number that is one in range.
    pub fn as_i64(&self) -> Option<i64> {
        json::int(self.b())
    }

    /// A number.
    pub fn as_f64(&self) -> Option<f64> {
        json::float(self.b())
    }

    /// `true` or `false`.
    pub fn as_bool(&self) -> Option<bool> {
        match self.text {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        }
    }

    /// An array's elements, in order; nothing if it is not an array or is
    /// broken.
    pub fn iter(&self) -> impl Iterator<Item = Json<'a>> + 'a {
        let this = *self;
        let mut at = if this.is_array() { Some(json::ws(this.b(), 1)) } else { None };
        std::iter::from_fn(move || {
            let b = this.b();
            let s = at?;
            if b.get(s) == Some(&b']') {
                at = None;
                return None;
            }
            let Ok(e) = json::value_end(b, s) else {
                at = None;
                return None;
            };
            let j = json::ws(b, e);
            at = match b.get(j) {
                Some(b',') => Some(json::ws(b, j + 1)),
                _ => None,
            };
            this.sub(s, e)
        })
    }

    /// An object's members, keys still escaped as in the text, in order;
    /// nothing if it is not an object or is broken.
    pub fn entries(&self) -> impl Iterator<Item = (&'a str, Json<'a>)> + 'a {
        let this = *self;
        let mut at = if this.is_object() { Some(json::ws(this.b(), 1)) } else { None };
        std::iter::from_fn(move || {
            let b = this.b();
            let s = at.take()?;
            if b.get(s) != Some(&b'"') {
                return None;
            }
            let (ke, _) = json::string_end(b, s).ok()?;
            let key = this.text.get(s + 1..ke - 1)?;
            let c = json::ws(b, ke);
            if b.get(c) != Some(&b':') {
                return None;
            }
            let vs = json::ws(b, c + 1);
            let ve = json::value_end(b, vs).ok()?;
            let j = json::ws(b, ve);
            if b.get(j) == Some(&b',') {
                at = Some(json::ws(b, j + 1));
            }
            Some((key, this.sub(vs, ve)?))
        })
    }
}

/// Whether the raw key `k`, still escaped, is `key`.
fn key_is(k: &[u8], key: &str) -> bool {
    if !k.contains(&b'\\') {
        return k == key.as_bytes();
    }
    let mut out = Vec::with_capacity(k.len());
    json::unescape(k, &mut out).is_ok() && out == key.as_bytes()
}

impl<'a> crate::value::FromValue<'a> for Json<'a> {
    fn from_value(v: crate::value::Value<'a>) -> crate::error::Result<Self> {
        match v {
            crate::value::Value::Json(s) => Ok(Json::new(s)),
            other => crate::value::mismatch(&other, "Json"),
        }
    }
}

impl std::fmt::Display for Json<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads() {
        let d = Json::new(r#" {"a":1,"b":[true,null,{"c":"x\"y"}],"d\u0065":2.5,"e":"plain","f":{},"g":[]} "#);
        assert!(d.is_object());
        assert_eq!(d.get("a").unwrap().as_i64(), Some(1));
        assert_eq!(d.get("de").unwrap().as_f64(), Some(2.5));
        assert_eq!(d.path("b.0").unwrap().as_bool(), Some(true));
        assert!(d.path("b.1").unwrap().is_null());
        assert_eq!(d.path("b.2.c").unwrap().as_str().unwrap(), "x\"y");
        assert!(matches!(d.get("e").unwrap().as_str(), Some(Cow::Borrowed("plain"))));
        assert_eq!(d.get("b").unwrap().iter().count(), 3);
        assert_eq!(d.get("g").unwrap().iter().count(), 0);
        assert_eq!(d.get("f").unwrap().entries().count(), 0);
        let keys: Vec<_> = d.entries().map(|(k, _)| k).collect();
        assert_eq!(keys, ["a", "b", "d\\u0065", "e", "f", "g"]);
        assert!(d.get("zz").is_none() && d.path("b.9").is_none() && d.path("a.x").is_none());
        assert!(d.get("a").unwrap().as_str().is_none() && d.get("e").unwrap().as_i64().is_none());
        assert!(Json::new("").is_null());
        for broken in ["{", "[1,", r#"{"a":}"#, r#""abc"#, "[1 2]", "{\"a\"1}"] {
            let j = Json::new(broken);
            let _ = (j.get("a"), j.at(0), j.as_str(), j.iter().count(), j.entries().count(), j.path("a.0"));
        }
    }
}
