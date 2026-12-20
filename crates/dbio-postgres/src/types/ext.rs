//! The types of two extensions: pgvector's `vector`, `halfvec` and
//! `sparsevec`, and `hstore`. Their OIDs differ from one database to the
//! next, so they travel as text whatever the column's OID: a result of an
//! unknown type comes as text, and a parameter is sent as text for the
//! server to parse as the parameter's type.
//!
//! Each has a view that reads the text in place and allocates nothing
//! ([`VectorRef`], [`SparseVectorRef`], [`HstoreRef`]) and an owned form.

use super::{Format, FromSql, IsNull, Oid, ToSql, bad, oid};
use crate::error::Result;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;
use std::io::Write;

/// The most elements pgvector's `vector` holds; `halfvec` holds twice as
/// many, and `sparsevec` this many that are not zero.
pub const MAX_VECTOR_DIMENSIONS: usize = 16000;

/// The value as text: sent as text, or in binary by a type whose binary form
/// is its text.
fn ext_text<T>(ty: Oid, format: Format, raw: &[u8]) -> Result<&str> {
    let textual = matches!(ty, oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME | oid::UNKNOWN);
    if format == Format::Binary && !textual {
        return Err(bad::<T>(ty, "pgvector and hstore values are read as text"));
    }
    std::str::from_utf8(raw).map_err(|_| bad::<T>(ty, "not UTF-8"))
}

fn write_f32<T>(out: &mut Vec<u8>, v: f32) -> Result<()> {
    if !v.is_finite() {
        return Err(bad::<T>(0, "a vector holds finite values only"));
    }
    // Debug is the shortest text that reads back as the same f32.
    write!(out, "{v:?}").map_err(|_| bad::<T>(0, "cannot write"))
}

// ---- vector and halfvec --------------------------------------------------

/// A value of pgvector's `vector` or `halfvec`. Written out it is the text
/// form, `[1,2.5,-3]`; a `halfvec` column rounds each element to half
/// precision. `Vector(&slice)` sends a slice without copying it; reading
/// into `Vector` (of a `Vec<f32>`) allocates, [`VectorRef`] does not.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Vector<T = Vec<f32>>(pub T);

impl<T: AsRef<[f32]>> ToSql for Vector<T> {
    fn type_oid(&self) -> Oid {
        oid::UNKNOWN
    }
    fn to_sql(&self, _ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        let v = self.0.as_ref();
        if v.is_empty() || v.len() > 2 * MAX_VECTOR_DIMENSIONS {
            return Err(bad::<Self>(0, "a vector holds 1 to 32000 elements"));
        }
        out.push(b'[');
        for (i, &x) in v.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write_f32::<Self>(out, x)?;
        }
        out.push(b']');
        Ok(IsNull::No(Format::Text))
    }
}

impl<'a> FromSql<'a> for Vector<Vec<f32>> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let r = VectorRef::from_sql(ty, format, raw)?;
        let mut v = Vec::with_capacity(r.len());
        r.copy_into(&mut v);
        Ok(Vector(v))
    }
}

/// A `vector` or `halfvec` read in place from its text: its elements are
/// parsed as they are iterated.
#[derive(Clone, Copy, Debug)]
pub struct VectorRef<'a> {
    body: &'a str,
    len: usize,
}

impl<'a> VectorRef<'a> {
    /// How many elements it has.
    pub fn len(&self) -> usize {
        self.len
    }
    /// Whether it has none, which pgvector never stores.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// The elements.
    pub fn iter(&self) -> impl Iterator<Item = f32> + 'a {
        let body = self.body;
        (!body.is_empty())
            .then_some(body)
            .into_iter()
            .flat_map(|b| b.split(','))
            .map(|s| s.trim().parse().unwrap_or(0.0))
    }
    /// Replaces what `out` holds with the elements, reusing its room.
    pub fn copy_into(&self, out: &mut Vec<f32>) {
        out.clear();
        out.extend(self.iter());
    }
}

impl<'a> FromSql<'a> for VectorRef<'a> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let s = ext_text::<Self>(ty, format, raw)?.trim();
        let body = s
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .ok_or_else(|| bad::<Self>(ty, "a vector is [x,y,...]"))?
            .trim();
        let mut len = 0;
        if !body.is_empty() {
            for e in body.split(',') {
                let x: f32 = e.trim().parse().map_err(|_| bad::<Self>(ty, "not a number"))?;
                if !x.is_finite() {
                    return Err(bad::<Self>(ty, "not a finite number"));
                }
                len += 1;
            }
        }
        Ok(VectorRef { body, len })
    }
}

// ---- sparsevec -----------------------------------------------------------

/// A value of pgvector's `sparsevec`: `dim` dimensions, of which those at
/// `indices` (from 0, ascending) hold `values` and the rest are zero. Its
/// text counts from 1, `{1:1.5,3:2}/5`; the conversion is made here.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SparseVector {
    /// How many dimensions.
    pub dim: u32,
    /// The dimensions that are not zero, from 0, ascending.
    pub indices: Vec<u32>,
    /// Their values.
    pub values: Vec<f32>,
}

impl SparseVector {
    /// The nonzero elements of a dense vector.
    pub fn from_dense(dense: &[f32]) -> Self {
        let mut s = SparseVector { dim: u32::try_from(dense.len()).unwrap_or(u32::MAX), ..Default::default() };
        for (i, &v) in dense.iter().enumerate() {
            if v != 0.0 {
                s.indices.push(u32::try_from(i).unwrap_or(u32::MAX));
                s.values.push(v);
            }
        }
        s
    }
    /// Every dimension, zeros included; `None` when an index is out of
    /// range or the two lists differ in length.
    pub fn to_dense(&self) -> Option<Vec<f32>> {
        if self.indices.len() != self.values.len() {
            return None;
        }
        let mut out = vec![0.0; usize::try_from(self.dim).ok()?];
        for (&i, &v) in self.indices.iter().zip(&self.values) {
            *out.get_mut(usize::try_from(i).ok()?)? = v;
        }
        Some(out)
    }
}

impl ToSql for SparseVector {
    fn type_oid(&self) -> Oid {
        oid::UNKNOWN
    }
    fn to_sql(&self, _ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if self.dim == 0 || self.indices.len() != self.values.len() || self.indices.len() > MAX_VECTOR_DIMENSIONS {
            return Err(bad::<Self>(0, "a sparsevec of no dimensions, or with indices and values that differ"));
        }
        out.push(b'{');
        let mut prev = None;
        for (n, (&i, &v)) in self.indices.iter().zip(&self.values).enumerate() {
            if prev.is_some_and(|p| i <= p) || i >= self.dim {
                return Err(bad::<Self>(0, "sparsevec indices out of order or out of range"));
            }
            prev = Some(i);
            if n > 0 {
                out.push(b',');
            }
            write!(out, "{}:", u64::from(i) + 1).map_err(|_| bad::<Self>(0, "cannot write"))?;
            write_f32::<Self>(out, v)?;
        }
        write!(out, "}}/{}", self.dim).map_err(|_| bad::<Self>(0, "cannot write"))?;
        Ok(IsNull::No(Format::Text))
    }
}

impl<'a> FromSql<'a> for SparseVector {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let r = SparseVectorRef::from_sql(ty, format, raw)?;
        let mut s = SparseVector { dim: r.dim, indices: Vec::with_capacity(r.nnz), values: Vec::with_capacity(r.nnz) };
        for (i, v) in r.iter() {
            s.indices.push(i);
            s.values.push(v);
        }
        Ok(s)
    }
}

/// A `sparsevec` read in place from its text.
#[derive(Clone, Copy, Debug)]
pub struct SparseVectorRef<'a> {
    body: &'a str,
    dim: u32,
    nnz: usize,
}

impl<'a> SparseVectorRef<'a> {
    /// How many dimensions.
    pub fn dim(&self) -> u32 {
        self.dim
    }
    /// How many are not zero.
    pub fn nnz(&self) -> usize {
        self.nnz
    }
    /// The dimensions that are not zero, from 0, with their values.
    pub fn iter(&self) -> impl Iterator<Item = (u32, f32)> + 'a {
        let body = self.body;
        (!body.is_empty()).then_some(body).into_iter().flat_map(|b| b.split(',')).map(|e| {
            let (i, v) = e.split_once(':').unwrap_or(("1", "0"));
            (i.trim().parse::<u32>().unwrap_or(1).saturating_sub(1), v.trim().parse().unwrap_or(0.0))
        })
    }
}

impl<'a> FromSql<'a> for SparseVectorRef<'a> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let s = ext_text::<Self>(ty, format, raw)?.trim();
        let malformed = || bad::<Self>(ty, "a sparsevec is {i:x,...}/dim");
        let (elems, dim) = s.rsplit_once('/').ok_or_else(malformed)?;
        let dim: u32 = dim.trim().parse().map_err(|_| malformed())?;
        let body = elems.trim().strip_prefix('{').and_then(|s| s.strip_suffix('}')).ok_or_else(malformed)?.trim();
        if dim == 0 {
            return Err(malformed());
        }
        let mut nnz = 0;
        let mut prev = 0u32;
        if !body.is_empty() {
            for e in body.split(',') {
                let (i, v) = e.split_once(':').ok_or_else(malformed)?;
                let i: u32 = i.trim().parse().map_err(|_| malformed())?;
                let v: f32 = v.trim().parse().map_err(|_| malformed())?;
                if i <= prev || i > dim || !v.is_finite() {
                    return Err(malformed());
                }
                prev = i;
                nnz += 1;
            }
        }
        Ok(SparseVectorRef { body, dim, nnz })
    }
}

// ---- hstore --------------------------------------------------------------

/// An `hstore` read in place from its text, `"a"=>"1", "b"=>NULL`. A key or
/// value is borrowed unless it holds a quote or a backslash, which the text
/// escapes.
#[derive(Clone, Copy, Debug)]
pub struct HstoreRef<'a> {
    text: &'a str,
    len: usize,
}

impl<'a> HstoreRef<'a> {
    /// How many pairs.
    pub fn len(&self) -> usize {
        self.len
    }
    /// Whether it has none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// The pairs, in the server's order; `None` for a NULL value.
    pub fn iter(&self) -> HstoreIter<'a> {
        HstoreIter { rest: self.text }
    }
    /// The value of `key`: `None` if it is not there, `Some(None)` if it is
    /// NULL.
    pub fn get(&self, key: &str) -> Option<Option<Cow<'a, str>>> {
        self.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
}

/// The pairs of an [`HstoreRef`].
pub struct HstoreIter<'a> {
    rest: &'a str,
}

impl<'a> Iterator for HstoreIter<'a> {
    type Item = Pair<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        // The text was checked when the view was made.
        next_pair(&mut self.rest).ok().flatten()
    }
}

/// The next pair of an hstore's text, and `rest` moved past it.
/// A key and its value, `None` for NULL.
type Pair<'a> = (Cow<'a, str>, Option<Cow<'a, str>>);

fn next_pair<'a>(rest: &mut &'a str) -> std::result::Result<Option<Pair<'a>>, ()> {
    let s = rest.trim_start();
    if s.is_empty() {
        *rest = s;
        return Ok(None);
    }
    let (key, s) = quoted(s)?;
    let s = s.trim_start().strip_prefix("=>").ok_or(())?.trim_start();
    let (value, s) = match s.strip_prefix("NULL") {
        Some(s) => (None, s),
        None => {
            let (v, s) = quoted(s)?;
            (Some(v), s)
        }
    };
    let s = s.trim_start();
    *rest = match s.strip_prefix(',') {
        Some(s) => s,
        None if s.is_empty() => s,
        None => return Err(()),
    };
    Ok(Some((key, value)))
}

/// A double-quoted string and what follows it, unescaped.
fn quoted(s: &str) -> std::result::Result<(Cow<'_, str>, &str), ()> {
    let body = s.strip_prefix('"').ok_or(())?;
    let mut escaped = false;
    let mut end = None;
    let mut skip = false;
    for (i, c) in body.char_indices() {
        if skip {
            skip = false;
            continue;
        }
        match c {
            '\\' => {
                escaped = true;
                skip = true;
            }
            '"' => {
                end = Some(i);
                break;
            }
            _ => {}
        }
    }
    let end = end.ok_or(())?;
    let (raw, after) = (body.get(..end).ok_or(())?, body.get(end + 1..).ok_or(())?);
    if !escaped {
        return Ok((Cow::Borrowed(raw), after));
    }
    let mut out = String::with_capacity(raw.len());
    let mut it = raw.chars();
    while let Some(c) = it.next() {
        out.push(if c == '\\' { it.next().ok_or(())? } else { c });
    }
    Ok((Cow::Owned(out), after))
}

impl<'a> FromSql<'a> for HstoreRef<'a> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let text = ext_text::<Self>(ty, format, raw)?;
        let mut rest = text;
        let mut len = 0;
        while let Some(_pair) = next_pair(&mut rest).map_err(|()| bad::<Self>(ty, "malformed hstore"))? {
            len += 1;
        }
        Ok(HstoreRef { text, len })
    }
}

impl<'a, S: BuildHasher + Default> FromSql<'a> for HashMap<String, Option<String>, S> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let h = HstoreRef::from_sql(ty, format, raw)?;
        let mut m = HashMap::with_capacity_and_hasher(h.len(), S::default());
        m.extend(h.iter().map(|(k, v)| (k.into_owned(), v.map(Cow::into_owned))));
        Ok(m)
    }
}

impl<'a> FromSql<'a> for BTreeMap<String, Option<String>> {
    fn from_sql(ty: Oid, format: Format, raw: &'a [u8]) -> Result<Self> {
        let h = HstoreRef::from_sql(ty, format, raw)?;
        Ok(h.iter().map(|(k, v)| (k.into_owned(), v.map(Cow::into_owned))).collect())
    }
}

fn write_hstore<'k, T>(out: &mut Vec<u8>, pairs: impl Iterator<Item = (&'k str, Option<&'k str>)>) -> Result<IsNull> {
    let quote = |out: &mut Vec<u8>, s: &str| -> Result<()> {
        if s.as_bytes().contains(&0) {
            return Err(bad::<T>(0, "an hstore cannot hold a NUL character"));
        }
        out.push(b'"');
        for &b in s.as_bytes() {
            if b == b'"' || b == b'\\' {
                out.push(b'\\');
            }
            out.push(b);
        }
        out.push(b'"');
        Ok(())
    };
    for (n, (k, v)) in pairs.enumerate() {
        if n > 0 {
            out.extend_from_slice(b", ");
        }
        quote(out, k)?;
        out.extend_from_slice(b"=>");
        match v {
            Some(v) => quote(out, v)?,
            None => out.extend_from_slice(b"NULL"),
        }
    }
    Ok(IsNull::No(Format::Text))
}

impl<K: AsRef<str>, V: AsRef<str>, S> ToSql for HashMap<K, Option<V>, S> {
    fn type_oid(&self) -> Oid {
        oid::UNKNOWN
    }
    fn to_sql(&self, _ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        write_hstore::<Self>(out, self.iter().map(|(k, v)| (k.as_ref(), v.as_ref().map(AsRef::as_ref))))
    }
}

impl<K: AsRef<str>, V: AsRef<str>> ToSql for BTreeMap<K, Option<V>> {
    fn type_oid(&self) -> Oid {
        oid::UNKNOWN
    }
    fn to_sql(&self, _ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        write_hstore::<Self>(out, self.iter().map(|(k, v)| (k.as_ref(), v.as_ref().map(AsRef::as_ref))))
    }
}

/// An `hstore` parameter from pairs, without building a map:
/// `Hstore(&[("a", Some("1")), ("b", None)])`.
#[derive(Clone, Copy, Debug)]
pub struct Hstore<'a>(pub &'a [(&'a str, Option<&'a str>)]);

impl ToSql for Hstore<'_> {
    fn type_oid(&self) -> Oid {
        oid::UNKNOWN
    }
    fn to_sql(&self, _ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        write_hstore::<Self>(out, self.0.iter().copied())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t<'a, T: FromSql<'a>>(s: &'a str) -> Result<T> {
        T::from_sql(99999, Format::Text, s.as_bytes())
    }

    #[test]
    fn vectors() {
        let v: VectorRef<'_> = t("[1,2.5,-3e-7]").unwrap();
        assert_eq!(v.len(), 3);
        assert_eq!(v.iter().collect::<Vec<_>>(), [1.0, 2.5, -3e-7]);
        assert_eq!(t::<Vector>(" [ 1 , 2 ] ").unwrap(), Vector(vec![1.0, 2.0]));
        for bad in ["", "[", "1,2", "[1,,2]", "[x]", "[NaN]", "[inf]", "[1]x"] {
            assert!(t::<VectorRef<'_>>(bad).is_err(), "{bad}");
        }
        let mut out = Vec::new();
        Vector([1.0f32, 0.1, -2.5e20]).to_sql(0, &mut out).unwrap();
        assert_eq!(out, b"[1.0,0.1,-2.5e20]");
        let back: Vector = t(std::str::from_utf8(&out).unwrap()).unwrap();
        assert_eq!(back.0, [1.0, 0.1, -2.5e20]);
        assert!(Vector(Vec::<f32>::new()).to_sql(0, &mut out).is_err());
        assert!(Vector([f32::NAN]).to_sql(0, &mut out).is_err());
    }

    #[test]
    fn sparse_vectors() {
        let s: SparseVector = t("{1:1.5,3:2}/5").unwrap();
        assert_eq!(s, SparseVector { dim: 5, indices: vec![0, 2], values: vec![1.5, 2.0] });
        assert_eq!(s.to_dense().unwrap(), [1.5, 0.0, 2.0, 0.0, 0.0]);
        assert_eq!(SparseVector::from_dense(&[1.5, 0.0, 2.0, 0.0, 0.0]), s);
        let mut out = Vec::new();
        s.to_sql(0, &mut out).unwrap();
        assert_eq!(out, b"{1:1.5,3:2.0}/5");
        assert_eq!(t::<SparseVector>("{}/3").unwrap().dim, 3);
        for bad in ["{1:1}", "{1:1}/0", "{2:1,1:1}/3", "{4:1}/3", "{0:1}/3", "{1}/3", "1:1/3", "{1:NaN}/3"] {
            assert!(t::<SparseVectorRef<'_>>(bad).is_err(), "{bad}");
        }
        let unordered = SparseVector { dim: 3, indices: vec![1, 0], values: vec![1.0, 1.0] };
        assert!(unordered.to_sql(0, &mut out).is_err());
    }

    #[test]
    fn hstores() {
        let h: HstoreRef<'_> = t(r#""a"=>"1", "b"=>NULL, "q\"uo\\te"=>"x\\y""#).unwrap();
        assert_eq!(h.len(), 3);
        let pairs: Vec<_> = h.iter().collect();
        assert!(matches!(pairs[0], (Cow::Borrowed("a"), Some(Cow::Borrowed("1")))));
        assert_eq!(pairs[1], (Cow::Borrowed("b"), None));
        assert_eq!(pairs[2], (Cow::Owned("q\"uo\\te".into()), Some(Cow::Owned("x\\y".into()))));
        assert_eq!(h.get("b"), Some(None));
        assert_eq!(h.get("c"), None);
        assert!(t::<HstoreRef<'_>>("").unwrap().is_empty());
        for bad in ["a=>b", r#""a"=>"#, r#""a"=>"b" "c"=>"d""#, r#""a"=>"b"#, r#""a"=>"b\"#, r#""a""#] {
            assert!(t::<HstoreRef<'_>>(bad).is_err(), "{bad}");
        }
        let m: BTreeMap<String, Option<String>> = t(r#""k"=>"v", "n"=>NULL"#).unwrap();
        let mut out = Vec::new();
        m.to_sql(0, &mut out).unwrap();
        assert_eq!(out, br#""k"=>"v", "n"=>NULL"#);
        out.clear();
        Hstore(&[("a\"b", Some("c\\d")), ("e", None)]).to_sql(0, &mut out).unwrap();
        assert_eq!(out, br#""a\"b"=>"c\\d", "e"=>NULL"#);
        assert!(Hstore(&[("a\0", None)]).to_sql(0, &mut out).is_err());
    }

    /// Broken text never panics.
    #[test]
    fn broken_values_never_panic() {
        let alphabet = b"[]{}/:,.\"\\=>NUL0129e- x";
        let mut seed = 0x9e37_79b9_u32;
        for _ in 0..20000 {
            let mut s = Vec::new();
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            for k in 0..(seed % 16) {
                let r = seed.rotate_left(k * 5);
                s.push(alphabet[(r as usize) % alphabet.len()]);
            }
            let s = String::from_utf8(s).unwrap();
            if let Ok(v) = t::<VectorRef<'_>>(&s) {
                let _ = v.iter().count();
            }
            if let Ok(v) = t::<SparseVectorRef<'_>>(&s) {
                let _ = v.iter().count();
            }
            if let Ok(h) = t::<HstoreRef<'_>>(&s) {
                assert_eq!(h.iter().count(), h.len());
            }
        }
    }
}
