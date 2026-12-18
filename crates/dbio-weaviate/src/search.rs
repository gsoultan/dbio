//! Searches: a `Get` query written as GraphQL from a [`GetRequest`], with
//! names checked and values quoted, and its hits read in place.

use crate::error::{Error, Result};
use crate::filter::{Where, check_name, check_uuid};
use crate::json;
use crate::result::{Span, Vector, floats};
use crate::row::{Cell, Row, split};
use crate::value::json_string;

/// A search near a vector.
#[derive(Clone, Copy, Debug, Default)]
pub struct NearVector<'a> {
    /// The vector.
    pub vector: &'a [f32],
    /// If set, how far a hit may be at most.
    pub distance: Option<f64>,
    /// If set, how certain a hit must be at least (cosine distance only).
    pub certainty: Option<f64>,
    /// The named vectors to search; empty for the class's own.
    pub target_vectors: &'a [&'a str],
}

/// A search near an object's vector.
#[derive(Clone, Copy, Debug, Default)]
pub struct NearObject<'a> {
    /// The object's id.
    pub id: &'a str,
    /// If set, how far a hit may be at most.
    pub distance: Option<f64>,
    /// The named vectors to search; empty for the class's own.
    pub target_vectors: &'a [&'a str],
}

/// A keyword search, BM25.
#[derive(Clone, Copy, Debug, Default)]
pub struct Bm25<'a> {
    /// The words.
    pub query: &'a str,
    /// The properties searched, each with an optional boost such as
    /// `title^2`; empty for all.
    pub properties: &'a [&'a str],
}

/// A search blending keywords and a vector.
#[derive(Clone, Copy, Debug, Default)]
pub struct Hybrid<'a> {
    /// The words.
    pub query: &'a str,
    /// How much the vector counts: 1 is all vector, 0 all keywords; `None`
    /// is Weaviate's 0.75.
    pub alpha: Option<f64>,
    /// The vector; empty has the class's vectorizer make one from the
    /// words.
    pub vector: &'a [f32],
    /// The properties the keywords search; empty for all.
    pub properties: &'a [&'a str],
    /// The named vectors to search; empty for the class's own.
    pub target_vectors: &'a [&'a str],
    /// `rankedFusion` or `relativeScoreFusion`; empty for Weaviate's.
    pub fusion_type: &'a str,
}

/// A search of one class: what to find, and what of each hit to return.
#[derive(Clone, Copy, Debug, Default)]
pub struct GetRequest<'a> {
    /// The class.
    pub class: &'a str,
    /// The properties to return.
    pub properties: &'a [&'a str],
    /// What else to return, such as `distance`, `certainty`, `score`,
    /// `explainScore` and `vector`; the id always comes.
    pub additional: &'a [&'a str],
    /// At most one of these four.
    pub near_vector: Option<NearVector<'a>>,
    /// A search near an object.
    pub near_object: Option<NearObject<'a>>,
    /// A keyword search.
    pub bm25: Option<Bm25<'a>>,
    /// A hybrid search.
    pub hybrid: Option<Hybrid<'a>>,
    /// A filter.
    pub filter: Option<&'a Where<'a>>,
    /// How many hits at most; 0 for Weaviate's limit.
    pub limit: u32,
    /// How many to skip.
    pub offset: u32,
    /// The id to page after, with no search.
    pub after: &'a str,
    /// Cuts the hits at the `autocut`th jump in score; 0 for none.
    pub autocut: u32,
    /// The tenant; empty for none.
    pub tenant: &'a str,
}

fn strings(q: &mut Vec<u8>, key: &str, v: &[&str]) {
    if v.is_empty() {
        return;
    }
    q.extend_from_slice(key.as_bytes());
    q.extend_from_slice(b":[");
    for (i, s) in v.iter().enumerate() {
        if i > 0 {
            q.push(b',');
        }
        json_string(q, s);
    }
    q.extend_from_slice(b"] ");
}

fn float(q: &mut Vec<u8>, key: &str, v: Option<f64>) -> Result<()> {
    if let Some(f) = v {
        q.extend_from_slice(key.as_bytes());
        q.push(b':');
        crate::value::json_float(q, f)?;
        q.push(b' ');
    }
    Ok(())
}

fn number(q: &mut Vec<u8>, key: &str, n: u32) {
    if n > 0 {
        q.extend_from_slice(key.as_bytes());
        q.push(b':');
        crate::http::put_usize(q, n as usize);
        q.push(b' ');
    }
}

impl GetRequest<'_> {
    /// Writes the GraphQL query into `q`.
    pub(crate) fn write(&self, q: &mut Vec<u8>) -> Result<()> {
        check_name(self.class)?;
        q.extend_from_slice(b"{Get{");
        q.extend_from_slice(self.class.as_bytes());
        q.push(b'(');
        let args = q.len();
        let searches =
            [self.near_vector.is_some(), self.near_object.is_some(), self.bm25.is_some(), self.hybrid.is_some()];
        if searches.iter().filter(|s| **s).count() > 1 {
            return Err(Error::Usage("a search has one of near_vector, near_object, bm25 and hybrid at most"));
        }
        if let Some(v) = &self.near_vector {
            q.extend_from_slice(b"nearVector:{vector:");
            floats(q, v.vector)?;
            q.push(b' ');
            float(q, "distance", v.distance)?;
            float(q, "certainty", v.certainty)?;
            strings(q, "targetVectors", v.target_vectors);
            q.extend_from_slice(b"} ");
        }
        if let Some(o) = &self.near_object {
            check_uuid(o.id)?;
            q.extend_from_slice(b"nearObject:{id:");
            json_string(q, o.id);
            q.push(b' ');
            float(q, "distance", o.distance)?;
            strings(q, "targetVectors", o.target_vectors);
            q.extend_from_slice(b"} ");
        }
        if let Some(k) = &self.bm25 {
            q.extend_from_slice(b"bm25:{query:");
            json_string(q, k.query);
            q.push(b' ');
            strings(q, "properties", k.properties);
            q.extend_from_slice(b"} ");
        }
        if let Some(h) = &self.hybrid {
            q.extend_from_slice(b"hybrid:{query:");
            json_string(q, h.query);
            q.push(b' ');
            float(q, "alpha", h.alpha)?;
            if !h.vector.is_empty() {
                q.extend_from_slice(b"vector:");
                floats(q, h.vector)?;
                q.push(b' ');
            }
            strings(q, "properties", h.properties);
            strings(q, "targetVectors", h.target_vectors);
            if !h.fusion_type.is_empty() {
                check_name(h.fusion_type)?;
                q.extend_from_slice(b"fusionType:");
                q.extend_from_slice(h.fusion_type.as_bytes());
                q.push(b' ');
            }
            q.extend_from_slice(b"} ");
        }
        if let Some(w) = self.filter {
            q.extend_from_slice(b"where:");
            w.write(q, true)?;
            q.push(b' ');
        }
        number(q, "limit", self.limit);
        number(q, "offset", self.offset);
        if !self.after.is_empty() {
            check_uuid(self.after)?;
            q.extend_from_slice(b"after:");
            json_string(q, self.after);
            q.push(b' ');
        }
        number(q, "autocut", self.autocut);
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
        q.push(b'{');
        for p in self.properties {
            check_name(p)?;
            q.extend_from_slice(p.as_bytes());
            q.push(b' ');
        }
        q.extend_from_slice(b"_additional{id");
        for a in self.additional {
            check_name(a)?;
            if *a != "id" {
                q.push(b' ');
                q.extend_from_slice(a.as_bytes());
            }
        }
        q.extend_from_slice(b"}}}}");
        Ok(())
    }
}

/// Where a hit is in the response.
pub(crate) type HitPos = (u32, u32);

/// A search's hits, best first, read one at a time where they lie. It
/// borrows the response until the client's next request.
pub struct Hits<'a> {
    pub(crate) page: &'a [u8],
    pub(crate) hits: &'a [HitPos],
    pub(crate) next: usize,
    pub(crate) cells: &'a mut Vec<Cell>,
    pub(crate) keys: &'a mut Vec<(u32, u32)>,
    pub(crate) scratch: &'a mut Vec<u8>,
}

/// One hit: its id and scores, and its properties by name.
#[derive(Clone, Copy, Debug)]
pub struct Hit<'h> {
    /// The object's id.
    pub id: &'h str,
    /// Its distance from the search's vector, if asked for.
    pub distance: Option<f64>,
    /// Its certainty, if asked for.
    pub certainty: Option<f64>,
    /// Its score from a keyword or hybrid search, if asked for.
    pub score: Option<f64>,
    /// Its vector, if asked for.
    pub vector: Vector<'h>,
    /// The hit as Weaviate sent it, the properties asked for and
    /// `_additional`: [`Row::get`] reads a property by name.
    pub row: Row<'h>,
}

impl<'h> Hit<'h> {
    /// A property, by name or position, converted to `T`.
    #[inline]
    pub fn get<T: crate::FromValue<'h>, I: crate::ColumnIndex>(&self, idx: I) -> Result<T> {
        self.row.get(idx)
    }
}

const BAD: Error = Error::Protocol("a malformed hit");

/// A score Weaviate sends as a number or as a string holding one.
fn score(b: &[u8], s: usize, e: usize) -> Option<f64> {
    let v = b.get(s..e)?;
    match v.first() {
        Some(b'"') => json::float(v.get(1..v.len().checked_sub(1)?)?),
        _ => json::float(v),
    }
}

impl Hits<'_> {
    /// How many hits there are.
    pub fn len(&self) -> usize {
        self.hits.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.hits.is_empty()
    }

    /// The next hit, or `None` after the last. It lives until the next
    /// call.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Hit<'_>>> {
        let Some(&(s, e)) = self.hits.get(self.next) else { return Ok(None) };
        self.next += 1;
        let b = self.page;
        split(b, s as usize, e as usize, self.cells, self.keys, self.scratch)?;
        let mut id = Span::default();
        let (mut distance, mut certainty, mut sc) = (None, None, None);
        let mut vector = (0, 0);
        let add = self.keys.iter().position(|&(ks, ke)| b.get(ks as usize..ke as usize) == Some(b"_additional"));
        if let Some(c) = add.and_then(|i| self.cells.get(i)) {
            let at = c.s as usize;
            if b.get(at) == Some(&b'{') {
                let scratch = &mut *self.scratch;
                json::object(b, at, |k, s, e| {
                    match k {
                        b"id" => id = Span::of(b, s, e, scratch)?,
                        b"distance" => distance = score(b, s, e),
                        b"certainty" => certainty = score(b, s, e),
                        b"score" => sc = score(b, s, e),
                        b"vector" if b.get(s) == Some(&b'[') => {
                            json::array(b, s, |s, e| {
                                if json::float(b.get(s..e).unwrap_or_default()).is_none() {
                                    return Err(BAD);
                                }
                                Ok(())
                            })?;
                            vector = (s, e);
                        }
                        _ => {}
                    }
                    Ok(())
                })?;
            }
        }
        let scratch: &[u8] = self.scratch;
        let text = |s: usize, e: usize| b.get(s..e).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default();
        Ok(Some(Hit {
            id: id.get(b, scratch),
            distance,
            certainty,
            score: sc,
            vector: Vector::from_raw(text(vector.0, vector.1)),
            row: Row { page: b, scratch, cells: self.cells, keys: self.keys, whole: (s, e) },
        }))
    }
}

impl std::fmt::Debug for Hits<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hits").field("len", &self.len()).field("next", &self.next).finish()
    }
}

/// Finds the hits of `{"Get":{"<class>":[...]}}`.
pub(crate) fn hits(b: &[u8], data: (usize, usize), class: &str, out: &mut Vec<HitPos>) -> Result<()> {
    out.clear();
    let Some(at) = crate::result::class_array(b, data, b"Get", class.as_bytes())? else { return Ok(()) };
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
        let w = Where::like(&["title"], "R\"*");
        let r = GetRequest {
            class: "Book",
            properties: &["title", "n"],
            additional: &["distance", "id"],
            near_vector: Some(NearVector { vector: &[0.5, 1.0], distance: Some(0.5), ..Default::default() }),
            filter: Some(&w),
            limit: 2,
            tenant: "t",
            ..Default::default()
        };
        r.write(&mut q).unwrap();
        assert_eq!(
            String::from_utf8(q.clone()).unwrap(),
            r#"{Get{Book(nearVector:{vector:[0.5,1.0] distance:0.5 } where:{operator:Like,path:["title"],valueText:"R\"*"} limit:2 tenant:"t"){title n _additional{id distance}}}}"#
        );
        q.clear();
        GetRequest { class: "A", ..Default::default() }.write(&mut q).unwrap();
        assert_eq!(q, b"{Get{A{_additional{id}}}}");
        for bad in [
            GetRequest { class: "a{", ..Default::default() },
            GetRequest { class: "A", properties: &["x}"], ..Default::default() },
            GetRequest { class: "A", after: "nope", ..Default::default() },
            GetRequest {
                class: "A",
                bm25: Some(Bm25::default()),
                hybrid: Some(Hybrid::default()),
                ..Default::default()
            },
            GetRequest {
                class: "A",
                hybrid: Some(Hybrid { fusion_type: "x y", ..Default::default() }),
                ..Default::default()
            },
        ] {
            q.clear();
            assert!(bad.write(&mut q).is_err(), "{bad:?}");
        }

        let b = br#"{"data":{"Get":{"Book":[{"_additional":{"certainty":0.99,"distance":1.7e-7,"id":"x\u0041","vector":[0.1,0.2],"score":"0.5"},"n":3,"title":"rust \u00e9"},{"_additional":{"id":"b"},"n":1}]}}}"#;
        let data = crate::result::graphql_data(b).unwrap();
        let mut pos = Vec::new();
        hits(b, data, "Book", &mut pos).unwrap();
        let (mut cells, mut keys, mut scratch) = (Vec::new(), Vec::new(), Vec::new());
        let mut h = Hits { page: b, hits: &pos, next: 0, cells: &mut cells, keys: &mut keys, scratch: &mut scratch };
        assert_eq!(h.len(), 2);
        let hit = h.next().unwrap().unwrap();
        assert_eq!((hit.id, hit.distance, hit.certainty, hit.score), ("xA", Some(1.7e-7), Some(0.99), Some(0.5)));
        assert_eq!(hit.vector.iter().collect::<Vec<_>>(), [0.1, 0.2]);
        assert_eq!((hit.get::<i64, _>("n").unwrap(), hit.get::<&str, _>("title").unwrap()), (3, "rust é"));
        let hit = h.next().unwrap().unwrap();
        assert_eq!((hit.id, hit.distance, hit.vector.is_empty()), ("b", None, true));
        assert!(h.next().unwrap().is_none());
        hits(b, data, "Other", &mut pos).unwrap();
        assert!(pos.is_empty());
    }
}
