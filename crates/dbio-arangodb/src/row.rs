//! Query results read in place, and bind parameters.

use crate::error::{Error, Result};
use crate::json;
use crate::value::{FromValue, ToJson, Value};
use crate::vpack;
use std::cell::OnceCell;

/// What a value of the current result is, and where.
pub(crate) const C_NULL: u8 = 0;
pub(crate) const C_TRUE: u8 = 1;
pub(crate) const C_FALSE: u8 = 2;
/// A number, its text in the page.
pub(crate) const C_NUM: u8 = 3;
/// A string with no escapes, its text (inside the quotes) in the page.
pub(crate) const C_STR: u8 = 4;
/// A string unescaped into the result's scratch.
pub(crate) const C_SCRATCH: u8 = 5;
/// An array or object, its JSON in the page.
pub(crate) const C_JSON: u8 = 6;
/// A VelocyPack number, at `s` in the page.
pub(crate) const C_VNUM: u8 = 7;
/// A VelocyPack array or object: the `s`th value of the result's JSON,
/// written when it is first asked for.
pub(crate) const C_VJSON: u8 = 8;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Cell {
    pub(crate) tag: u8,
    pub(crate) s: u32,
    pub(crate) e: u32,
}

fn cell(buf: &[u8], s: usize, e: usize, scratch: &mut Vec<u8>) -> Result<Cell> {
    Ok(match buf.get(s) {
        Some(b'n') => Cell { tag: C_NULL, s: 0, e: 0 },
        Some(b't') => Cell { tag: C_TRUE, s: 0, e: 0 },
        Some(b'f') => Cell { tag: C_FALSE, s: 0, e: 0 },
        Some(b'"') => {
            let raw = buf.get(s + 1..e.saturating_sub(1)).unwrap_or_default();
            if raw.contains(&b'\\') {
                let at = scratch.len();
                json::unescape(raw, scratch)?;
                Cell { tag: C_SCRATCH, s: at as u32, e: scratch.len() as u32 }
            } else {
                Cell { tag: C_STR, s: (s + 1) as u32, e: (e - 1) as u32 }
            }
        }
        Some(b'[' | b'{') => Cell { tag: C_JSON, s: s as u32, e: e as u32 },
        _ => Cell { tag: C_NUM, s: s as u32, e: e as u32 },
    })
}

/// Splits the result at `buf[s..e]`: an object into its attributes, each
/// key's raw text in `keys`; anything else into one value.
pub(crate) fn split(
    buf: &[u8],
    s: usize,
    e: usize,
    cells: &mut Vec<Cell>,
    keys: &mut Vec<(u32, u32)>,
    scratch: &mut Vec<u8>,
) -> Result<()> {
    cells.clear();
    keys.clear();
    scratch.clear();
    if buf.get(s) == Some(&b'{') {
        let end = json::object(buf, s, |k, vs, ve| {
            // The key is a slice of buf: its position is found from its
            // address range.
            let ks = (k.as_ptr() as usize).wrapping_sub(buf.as_ptr() as usize);
            keys.push((ks as u32, (ks + k.len()) as u32));
            cells.push(cell(buf, vs, ve, scratch)?);
            Ok(())
        })?;
        if end != e {
            return Err(Error::Protocol("a malformed result"));
        }
    } else {
        cells.push(cell(buf, s, e, scratch)?);
    }
    Ok(())
}

/// Splits the VelocyPack result at `buf[s..]` as [`split`] does JSON: the
/// keys and strings are where they lie, numbers are read when asked for,
/// and arrays and objects are written as JSON only when asked for.
pub(crate) fn split_vpack(
    buf: &[u8],
    s: usize,
    cells: &mut Vec<Cell>,
    keys: &mut Vec<(u32, u32)>,
    scratch: &mut Vec<u8>,
) -> Result<()> {
    cells.clear();
    keys.clear();
    scratch.clear();
    if vpack::is_object(buf, s) {
        let mut it = vpack::items(buf, s)?;
        while let Some(k) = it.next() {
            let (k, ke) = k?;
            let key = vpack::str_at(buf, k)?;
            keys.push(((ke - key.len()) as u32, ke as u32));
            let (v, ve) = it.next().ok_or(MISMATCH)??;
            cells.push(vcell(buf, v, ve, cells.len())?);
        }
    } else {
        cells.push(vcell(buf, s, vpack::size(buf, s)? + s, 0)?);
    }
    Ok(())
}

#[inline]
fn vcell(buf: &[u8], at: usize, e: usize, n: usize) -> Result<Cell> {
    Ok(match vpack::scalar(buf, at)? {
        vpack::Scalar::Null => Cell { tag: C_NULL, s: 0, e: 0 },
        vpack::Scalar::Bool(true) => Cell { tag: C_TRUE, s: 0, e: 0 },
        vpack::Scalar::Bool(false) => Cell { tag: C_FALSE, s: 0, e: 0 },
        vpack::Scalar::Str(t) => Cell { tag: C_STR, s: (e - t.len()) as u32, e: e as u32 },
        vpack::Scalar::Nested => Cell { tag: C_VJSON, s: n as u32, e: 0 },
        vpack::Scalar::Int(_) | vpack::Scalar::Double(_) => Cell { tag: C_VNUM, s: at as u32, e: 0 },
    })
}

/// A VelocyPack result's JSON, written the first time it is asked for into
/// buffers the connection keeps, and where each of its values went.
#[derive(Default)]
pub(crate) struct Lazy {
    done: OnceCell<Written>,
    spare: std::cell::Cell<Written>,
}

/// JSON written, and where each value of the result went in it.
type Written = (Vec<u8>, Vec<(u32, u32)>);

impl std::fmt::Debug for Lazy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Lazy")
    }
}

/// The most a result's JSON buffer keeps between results.
const LAZY_KEEP: usize = 1 << 20;

impl Lazy {
    /// Forgets the JSON written, keeping its buffers.
    pub(crate) fn reset(&mut self) {
        if let Some(mut v) = self.done.take() {
            if v.0.capacity() > LAZY_KEEP {
                v.0 = Vec::new();
            }
            self.spare.set(v);
        }
    }

    /// The JSON of the value at `at`, written when first asked for.
    pub(crate) fn text(&self, page: &[u8], at: usize) -> &str {
        std::str::from_utf8(&self.get(page, at).0).unwrap_or_default()
    }

    fn get(&self, page: &[u8], at: usize) -> &Written {
        self.done.get_or_init(|| {
            let (mut json, mut pos) = self.spare.take();
            json.clear();
            pos.clear();
            if vpack::row_json(page, at, &mut json, &mut pos).is_err() {
                json.clear();
                pos.clear();
            }
            (json, pos)
        })
    }
}

/// One query result, borrowing the batch it came in. It lives until the
/// next result is read, and copies nothing: `&str` values point into the
/// connection's read buffer, or, for text with escapes, into a buffer the
/// connection keeps for the result.
///
/// A result that is an object, such as a document, has a value per
/// attribute, found by name or by position in the order the server sent
/// them; any other result, such as `RETURN u.name`, is one value, at
/// position 0. The whole result is [`Row::json`].
#[derive(Clone, Copy)]
pub struct Row<'r> {
    pub(crate) page: &'r [u8],
    pub(crate) scratch: &'r [u8],
    pub(crate) cells: &'r [Cell],
    pub(crate) keys: &'r [(u32, u32)],
    pub(crate) whole: (u32, u32),
    /// For a VelocyPack result, its JSON when asked for.
    pub(crate) lazy: Option<&'r Lazy>,
}

const MISMATCH: Error = Error::Protocol("a malformed value");

fn utf8(b: &[u8]) -> Result<&str> {
    std::str::from_utf8(b).map_err(|_| Error::conversion("string", "&str", "the text is not UTF-8"))
}

impl<'r> Row<'r> {
    /// The number of values: the attributes of an object, or 1.
    #[inline]
    pub fn len(&self) -> usize {
        self.cells.len()
    }

    /// Whether the result is an empty object.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }

    /// Whether the result is an object, such as a document.
    #[inline]
    pub fn is_object(&self) -> bool {
        if self.lazy.is_some() {
            return vpack::is_object(self.page, self.whole.0 as usize);
        }
        self.page.get(self.whole.0 as usize) == Some(&b'{')
    }

    /// The whole result, as JSON.
    #[inline]
    pub fn json(&self) -> &'r str {
        if let Some(lazy) = self.lazy {
            return lazy.text(self.page, self.whole.0 as usize);
        }
        self.page
            .get(self.whole.0 as usize..self.whole.1 as usize)
            .and_then(|b| std::str::from_utf8(b).ok())
            .unwrap_or_default()
    }

    /// The `i`th attribute's name, as the server wrote it.
    pub fn key(&self, i: usize) -> Option<&'r str> {
        let (s, e) = *self.keys.get(i)?;
        self.page.get(s as usize..e as usize).and_then(|b| std::str::from_utf8(b).ok())
    }

    /// A value, by position or by attribute name, converted to `T`.
    #[inline]
    pub fn get<T: FromValue<'r>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        T::from_value(self.value(idx)?)
    }

    /// A value, by position or by attribute name.
    pub fn value<I: ColumnIndex>(&self, idx: I) -> Result<Value<'r>> {
        let i = idx.index(self).ok_or(Error::ColumnNotFound)?;
        let c = self.cells.get(i).ok_or(Error::ColumnNotFound)?;
        let (s, e) = (c.s as usize, c.e as usize);
        Ok(match c.tag {
            C_NULL => Value::Null,
            C_TRUE => Value::Bool(true),
            C_FALSE => Value::Bool(false),
            C_JSON => Value::Json(utf8(self.page.get(s..e).ok_or(MISMATCH)?)?),
            C_NUM => {
                let b = self.page.get(s..e).ok_or(MISMATCH)?;
                match json::int(b) {
                    Some(n) => Value::Int(n),
                    None => Value::Double(json::float(b).ok_or(MISMATCH)?),
                }
            }
            C_STR => Value::Str(utf8(self.page.get(s..e).ok_or(MISMATCH)?)?),
            C_SCRATCH => Value::Str(utf8(self.scratch.get(s..e).ok_or(MISMATCH)?)?),
            C_VNUM => match vpack::scalar(self.page, s)? {
                vpack::Scalar::Int(n) => Value::Int(n),
                vpack::Scalar::Double(f) => Value::Double(f),
                _ => return Err(MISMATCH),
            },
            C_VJSON => {
                let (json, pos) = self.lazy.ok_or(MISMATCH)?.get(self.page, self.whole.0 as usize);
                let &(a, b) = pos.get(s).ok_or(MISMATCH)?;
                Value::Json(utf8(json.get(a as usize..b as usize).ok_or(MISMATCH)?)?)
            }
            _ => return Err(MISMATCH),
        })
    }

    /// Whether a value is null, or missing.
    #[inline]
    pub fn is_null<I: ColumnIndex>(&self, idx: I) -> bool {
        idx.index(self).and_then(|i| self.cells.get(i)).is_none_or(|c| c.tag == C_NULL)
    }
}

impl std::fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.json())
    }
}

/// A value's position, or an attribute's name.
pub trait ColumnIndex {
    /// The position, if there is such a value.
    fn index(&self, row: &Row<'_>) -> Option<usize>;
}

impl ColumnIndex for usize {
    #[inline(always)]
    fn index(&self, row: &Row<'_>) -> Option<usize> {
        (*self < row.cells.len()).then_some(*self)
    }
}

impl ColumnIndex for &str {
    /// The attribute of this name, as the server wrote it.
    fn index(&self, row: &Row<'_>) -> Option<usize> {
        let name = self.as_bytes();
        row.keys.iter().position(|&(s, e)| row.page.get(s as usize..e as usize) == Some(name))
    }
}

/// A type built from a whole result, such as a tuple of its values.
pub trait FromRow: Sized {
    /// Builds the value.
    fn from_row(row: &Row<'_>) -> Result<Self>;
}

macro_rules! from_row_tuple {
    ($($t:ident $i:tt),+) => {
        impl<$($t: for<'a> FromValue<'a>),+> FromRow for ($($t,)+) {
            #[inline]
            fn from_row(row: &Row<'_>) -> Result<Self> {
                Ok(($(row.get::<$t, usize>($i)?,)+))
            }
        }
    };
}
from_row_tuple!(A 0);
from_row_tuple!(A 0, B 1);
from_row_tuple!(A 0, B 1, C 2);
from_row_tuple!(A 0, B 1, C 2, D 3);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
from_row_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);

// ---- bind parameters ----------------------------------------------------------

/// Writes a query's bind parameters, as the members of its `bindVars`.
pub struct Binder<'a> {
    pub(crate) out: &'a mut Vec<u8>,
    pub(crate) n: usize,
}

impl Binder<'_> {
    /// Binds `@name`, or `@@name` with `name` given as `@name`, to `v`.
    #[inline]
    pub fn bind<T: ToJson + ?Sized>(&mut self, name: &str, v: &T) -> Result<()> {
        if name.is_empty() {
            return Err(Error::Usage("a bind parameter with no name"));
        }
        if self.n > 0 {
            self.out.push(b',');
        }
        self.n += 1;
        crate::value::json_string(self.out, name);
        self.out.push(b':');
        v.write_json(self.out)
    }
}

/// A query's bind parameters: `()` for none, a tuple of `(name, value)`
/// pairs, or a slice of `(&str, &dyn ToJson)`. A name is the parameter's
/// without its `@`: `("min", 21)` for `@min`, `("@coll", "users")` for
/// `@@coll`.
///
/// Tuples are written with no dynamic dispatch and no allocation.
pub trait BindVars {
    /// How many there are.
    fn count(&self) -> usize;
    /// Binds each.
    fn encode(&self, b: &mut Binder<'_>) -> Result<()>;
}

impl BindVars for () {
    #[inline(always)]
    fn count(&self) -> usize {
        0
    }
    #[inline(always)]
    fn encode(&self, _: &mut Binder<'_>) -> Result<()> {
        Ok(())
    }
}

macro_rules! bind_tuple {
    ($n:expr; $($t:ident $i:tt),+) => {
        impl<$($t: ToJson),+> BindVars for ($((&str, $t),)+) {
            #[inline]
            fn count(&self) -> usize {
                $n
            }
            #[inline]
            fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
                $(b.bind(self.$i.0, &self.$i.1)?;)+
                Ok(())
            }
        }
    };
}
bind_tuple!(1; A 0);
bind_tuple!(2; A 0, B 1);
bind_tuple!(3; A 0, B 1, C 2);
bind_tuple!(4; A 0, B 1, C 2, D 3);
bind_tuple!(5; A 0, B 1, C 2, D 3, E 4);
bind_tuple!(6; A 0, B 1, C 2, D 3, E 4, F 5);
bind_tuple!(7; A 0, B 1, C 2, D 3, E 4, F 5, G 6);
bind_tuple!(8; A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);

impl BindVars for [(&str, &(dyn ToJson + Sync))] {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        for (k, v) in self {
            b.bind(k, *v)?;
        }
        Ok(())
    }
}

impl<const N: usize> BindVars for [(&str, &(dyn ToJson + Sync)); N] {
    fn count(&self) -> usize {
        N
    }
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        self.as_slice().encode(b)
    }
}

impl BindVars for Vec<(&str, &(dyn ToJson + Sync))> {
    fn count(&self) -> usize {
        self.len()
    }
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        self.as_slice().encode(b)
    }
}

impl<B: BindVars + ?Sized> BindVars for &B {
    #[inline]
    fn count(&self) -> usize {
        (**self).count()
    }
    #[inline]
    fn encode(&self, b: &mut Binder<'_>) -> Result<()> {
        (**self).encode(b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn results() {
        let page = br#"{"a":1,"s":"x\"y","d":1.5,"b":true,"o":{"k":[1]},"n":null}"#;
        let (mut cells, mut keys, mut scratch) = (Vec::new(), Vec::new(), Vec::new());
        split(page, 0, page.len(), &mut cells, &mut keys, &mut scratch).unwrap();
        let r = Row { page, scratch: &scratch, cells: &cells, keys: &keys, whole: (0, page.len() as u32), lazy: None };
        assert!(r.is_object());
        assert_eq!((r.len(), r.key(1)), (6, Some("s")));
        assert_eq!(r.get::<i64, _>("a").unwrap(), 1);
        assert_eq!(r.get::<&str, _>("s").unwrap(), "x\"y");
        assert_eq!(r.get::<f64, _>(2).unwrap(), 1.5);
        assert!(r.get::<bool, _>("b").unwrap());
        assert_eq!(r.value("o").unwrap(), Value::Json(r#"{"k":[1]}"#));
        assert!(r.is_null("n") && r.is_null("missing"));
        assert!(r.get::<i64, _>("s").is_err());
        assert!(matches!(r.value("zz"), Err(Error::ColumnNotFound)));
        let page = br#"["a",7]"#;
        split(page, 5, 6, &mut cells, &mut keys, &mut scratch).unwrap();
        let r = Row { page, scratch: &scratch, cells: &cells, keys: &keys, whole: (5, 6), lazy: None };
        assert_eq!((r.get::<i32, _>(0).unwrap(), r.json(), r.is_object()), (7, "7", false));

        let mut out = Vec::new();
        let mut b = Binder { out: &mut out, n: 0 };
        (("min", 21), ("@coll", "users")).encode(&mut b).unwrap();
        assert_eq!(out, br#""min":21,"@coll":"users""#);
        assert!(Binder { out: &mut out, n: 0 }.bind("", &1).is_err());
    }
}
