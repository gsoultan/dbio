//! Aggregations: an `Aggregate` query written as GraphQL from an
//! [`Aggregate`], and its groups read in place.

use crate::error::{Error, Result};
use crate::filter::{Where, check_name};
use crate::json;
use crate::result::floats;
use crate::row::{C_FALSE, C_JSON, C_NULL, C_NUM, C_SCRATCH, C_STR, C_TRUE, cell};
use crate::search::NearVector;
use crate::value::{Value, json_string};

/// The metrics to read of one property, such as `count`, `mean`, `sum`,
/// `minimum`, `maximum`, `median` and `mode` for numbers, `totalTrue` and
/// `percentageTrue` for booleans, and `topOccurrences` for text.
#[derive(Clone, Copy, Debug, Default)]
pub struct Metrics<'a> {
    /// The property.
    pub property: &'a str,
    /// Its metrics.
    pub metrics: &'a [&'a str],
}

/// An aggregation of a class: the object count and the metrics of
/// properties, of all objects or of each group.
#[derive(Clone, Copy, Debug, Default)]
pub struct Aggregate<'a> {
    /// The class.
    pub class: &'a str,
    /// The properties' metrics.
    pub fields: &'a [Metrics<'a>],
    /// Groups by this property path; empty for one group of all.
    pub group_by: &'a [&'a str],
    /// A filter.
    pub filter: Option<&'a Where<'a>>,
    /// Aggregates the objects nearest this vector only, with
    /// `object_limit`.
    pub near_vector: Option<NearVector<'a>>,
    /// How many objects a vector search aggregates; 0 for all.
    pub object_limit: u32,
    /// How many groups at most; 0 for all.
    pub limit: u32,
    /// The tenant; empty for none.
    pub tenant: &'a str,
}

impl Aggregate<'_> {
    /// Writes the GraphQL query into `q`.
    pub(crate) fn write(&self, q: &mut Vec<u8>) -> Result<()> {
        check_name(self.class)?;
        q.extend_from_slice(b"{Aggregate{");
        q.extend_from_slice(self.class.as_bytes());
        q.push(b'(');
        let args = q.len();
        if !self.group_by.is_empty() {
            q.extend_from_slice(b"groupBy:[");
            for (i, p) in self.group_by.iter().enumerate() {
                check_name(p)?;
                if i > 0 {
                    q.push(b',');
                }
                json_string(q, p);
            }
            q.extend_from_slice(b"] ");
        }
        if let Some(w) = self.filter {
            q.extend_from_slice(b"where:");
            w.write(q, true)?;
            q.push(b' ');
        }
        if let Some(v) = &self.near_vector {
            q.extend_from_slice(b"nearVector:{vector:");
            floats(q, v.vector)?;
            if let Some(d) = v.distance {
                q.extend_from_slice(b" distance:");
                crate::value::json_float(q, d)?;
            }
            if let Some(c) = v.certainty {
                q.extend_from_slice(b" certainty:");
                crate::value::json_float(q, c)?;
            }
            q.extend_from_slice(b"} ");
        }
        for (key, n) in [("objectLimit", self.object_limit), ("limit", self.limit)] {
            if n > 0 {
                q.extend_from_slice(key.as_bytes());
                q.push(b':');
                crate::http::put_usize(q, n as usize);
                q.push(b' ');
            }
        }
        if !self.tenant.is_empty() {
            q.extend_from_slice(b"tenant:");
            json_string(q, self.tenant);
            q.push(b' ');
        }
        if q.len() == args {
            q.pop();
        } else {
            if q.last() == Some(&b' ') {
                q.pop();
            }
            q.push(b')');
        }
        q.extend_from_slice(b"{meta{count}");
        if !self.group_by.is_empty() {
            q.extend_from_slice(b" groupedBy{value}");
        }
        for f in self.fields {
            check_name(f.property)?;
            if f.metrics.is_empty() {
                return Err(Error::Usage("a property aggregated with no metrics"));
            }
            q.push(b' ');
            q.extend_from_slice(f.property.as_bytes());
            q.push(b'{');
            for (i, m) in f.metrics.iter().enumerate() {
                check_name(m)?;
                if i > 0 {
                    q.push(b' ');
                }
                q.extend_from_slice(m.as_bytes());
                if *m == "topOccurrences" {
                    q.extend_from_slice(b"{value occurs}");
                }
            }
            q.push(b'}');
        }
        q.extend_from_slice(b"}}}");
        Ok(())
    }
}

const BAD: Error = Error::Protocol("a malformed aggregation");

/// The value at `b[s..e]`; a string with escapes is unescaped into
/// `scratch`, which is cleared first.
fn value_at<'a>(b: &'a [u8], s: usize, e: usize, scratch: &'a mut Vec<u8>) -> Result<Value<'a>> {
    scratch.clear();
    let c = cell(b, s, e, scratch)?;
    let scratch: &'a [u8] = scratch;
    let (s, e) = (c.s as usize, c.e as usize);
    let text = |from: &'a [u8]| from.get(s..e).and_then(|t| std::str::from_utf8(t).ok()).ok_or(BAD);
    Ok(match c.tag {
        C_NULL => Value::Null,
        C_TRUE => Value::Bool(true),
        C_FALSE => Value::Bool(false),
        C_JSON => Value::Json(text(b)?),
        C_NUM => {
            let t = b.get(s..e).ok_or(BAD)?;
            match json::int(t) {
                Some(n) => Value::Int(n),
                None => Value::Double(json::float(t).ok_or(BAD)?),
            }
        }
        C_STR => Value::Str(text(b)?),
        C_SCRATCH => Value::Str(text(scratch)?),
        _ => return Err(BAD),
    })
}

/// Where `key` is in the object at `b[s..]`.
fn find(b: &[u8], s: usize, key: &[u8]) -> Result<Option<(usize, usize)>> {
    if b.get(s) != Some(&b'{') {
        return Ok(None);
    }
    let mut at = None;
    json::object(b, s, |k, vs, ve| {
        if at.is_none() && k == key {
            at = Some((vs, ve));
        }
        Ok(())
    })?;
    Ok(at)
}

/// An aggregation's groups, read one at a time where they lie. Borrows
/// the response until the client's next request.
pub struct Groups<'a> {
    pub(crate) page: &'a [u8],
    pub(crate) groups: &'a [(u32, u32)],
    pub(crate) next: usize,
    pub(crate) scratch: &'a mut Vec<u8>,
}

impl std::fmt::Debug for Groups<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Groups").field("len", &self.groups.len()).field("next", &self.next).finish()
    }
}

impl Groups<'_> {
    /// How many groups there are.
    pub fn len(&self) -> usize {
        self.groups.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// The next group, or `None` after the last. It lives until the next
    /// call.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Group<'_>>> {
        let Some(&(s, e)) = self.groups.get(self.next) else { return Ok(None) };
        self.next += 1;
        Ok(Some(Group { page: self.page, s: s as usize, e: e as usize, scratch: self.scratch }))
    }
}

/// One group of an aggregation.
pub struct Group<'g> {
    page: &'g [u8],
    s: usize,
    e: usize,
    scratch: &'g mut Vec<u8>,
}

impl std::fmt::Debug for Group<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.json())
    }
}

impl Group<'_> {
    /// The group as JSON.
    pub fn json(&self) -> &str {
        self.page.get(self.s..self.e).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default()
    }

    /// How many objects it has.
    pub fn count(&self) -> Result<u64> {
        let b = self.page;
        let Some((s, _)) = find(b, self.s, b"meta")? else { return Ok(0) };
        let Some((s, e)) = find(b, s, b"count")? else { return Ok(0) };
        b.get(s..e).and_then(json::int).and_then(|n| u64::try_from(n).ok()).ok_or(BAD)
    }

    /// The value the group's objects share, for a grouped aggregation;
    /// Weaviate sends it as text.
    pub fn grouped_by(&mut self) -> Result<Value<'_>> {
        let b = self.page;
        let Some((s, _)) = find(b, self.s, b"groupedBy")? else { return Ok(Value::Null) };
        let Some((s, e)) = find(b, s, b"value")? else { return Ok(Value::Null) };
        value_at(b, s, e, self.scratch)
    }

    /// A metric of a property, such as `("price", "mean")`.
    pub fn metric(&mut self, property: &str, metric: &str) -> Result<Value<'_>> {
        let b = self.page;
        let Some((s, _)) = find(b, self.s, property.as_bytes())? else { return Ok(Value::Null) };
        let Some((s, e)) = find(b, s, metric.as_bytes())? else { return Ok(Value::Null) };
        value_at(b, s, e, self.scratch)
    }

    /// A number metric as `f64`, `None` if there is none (such as the mean
    /// of no objects).
    pub fn number(&mut self, property: &str, metric: &str) -> Result<Option<f64>> {
        Ok(match self.metric(property, metric)? {
            Value::Int(n) => Some(n as f64),
            Value::Double(d) => Some(d),
            Value::Null => None,
            v => return Err(Error::conversion(v.kind(), "f64", "not a number")),
        })
    }

    /// A text property's most frequent values, most frequent first: calls
    /// `each` with each value and how often it occurs.
    pub fn top_occurrences(&mut self, property: &str, mut each: impl FnMut(Value<'_>, u64)) -> Result<()> {
        let b = self.page;
        let Some((s, _)) = find(b, self.s, property.as_bytes())? else { return Ok(()) };
        let Some((s, _)) = find(b, s, b"topOccurrences")? else { return Ok(()) };
        if b.get(s) != Some(&b'[') {
            return Ok(());
        }
        let scratch = &mut *self.scratch;
        json::array(b, s, |s, _| {
            let (mut v, mut n) = ((0, 0), 0);
            json::object(b, s, |k, vs, ve| {
                match k {
                    b"value" => v = (vs, ve),
                    b"occurs" => {
                        n = b.get(vs..ve).and_then(json::int).and_then(|n| u64::try_from(n).ok()).ok_or(BAD)?
                    }
                    _ => {}
                }
                Ok(())
            })?;
            each(value_at(b, v.0, v.1, scratch)?, n);
            Ok(())
        })?;
        Ok(())
    }
}

/// Finds the groups of `{"Aggregate":{"<class>":[...]}}`.
pub(crate) fn groups(b: &[u8], data: (usize, usize), class: &str, out: &mut Vec<(u32, u32)>) -> Result<()> {
    out.clear();
    let Some(at) = crate::result::class_array(b, data, b"Aggregate", class.as_bytes())? else { return Ok(()) };
    json::array(b, at, |s, e| {
        if b.get(s) != Some(&b'{') {
            return Err(BAD);
        }
        out.push((s as u32, e as u32));
        Ok(())
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries() {
        let mut q = Vec::new();
        let f = [
            Metrics { property: "price", metrics: &["mean", "maximum"] },
            Metrics { property: "t", metrics: &["topOccurrences"] },
        ];
        Aggregate { class: "Book", fields: &f, group_by: &["city"], limit: 3, ..Default::default() }
            .write(&mut q)
            .unwrap();
        assert_eq!(
            std::str::from_utf8(&q).unwrap(),
            r#"{Aggregate{Book(groupBy:["city"] limit:3){meta{count} groupedBy{value} price{mean maximum} t{topOccurrences{value occurs}}}}}"#
        );
        q.clear();
        Aggregate { class: "Book", ..Default::default() }.write(&mut q).unwrap();
        assert_eq!(std::str::from_utf8(&q).unwrap(), "{Aggregate{Book{meta{count}}}}");
        let bad = [Metrics { property: "p", metrics: &["x}"] }];
        assert!(Aggregate { class: "Book", fields: &bad, ..Default::default() }.write(&mut Vec::new()).is_err());
        let none = [Metrics { property: "p", metrics: &[] }];
        assert!(Aggregate { class: "Book", fields: &none, ..Default::default() }.write(&mut Vec::new()).is_err());
    }

    #[test]
    fn groups_read() {
        let b = br#"{"Aggregate":{"B":[{"groupedBy":{"path":["c"],"value":"L\"x"},"meta":{"count":2},"p":{"mean":1.5,"maximum":2,"mode":null},"t":{"topOccurrences":[{"occurs":2,"value":"a"},{"occurs":1,"value":"b\\c"}]}}]}}"#;
        let mut pos = Vec::new();
        groups(b, (0, b.len()), "B", &mut pos).unwrap();
        let mut scratch = Vec::new();
        let mut gs = Groups { page: b, groups: &pos, next: 0, scratch: &mut scratch };
        let mut g = gs.next().unwrap().unwrap();
        assert_eq!(g.count().unwrap(), 2);
        assert_eq!(g.grouped_by().unwrap(), Value::Str("L\"x"));
        assert_eq!(g.number("p", "mean").unwrap(), Some(1.5));
        assert_eq!(g.number("p", "maximum").unwrap(), Some(2.0));
        assert_eq!(g.number("p", "mode").unwrap(), None);
        assert_eq!(g.metric("p", "nope").unwrap(), Value::Null);
        let mut top = Vec::new();
        g.top_occurrences("t", |v, n| top.push((format!("{v:?}"), n))).unwrap();
        assert_eq!(top, [("Str(\"a\")".to_string(), 2), ("Str(\"b\\\\c\")".to_string(), 1)]);
        assert!(gs.next().unwrap().is_none());
    }
}
