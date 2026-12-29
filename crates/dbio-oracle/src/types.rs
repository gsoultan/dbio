//! Converting values to and from Oracle's types.
//!
//! [`FromSql`] reads a column's bytes as they arrived (text already UTF-8:
//! the driver converts other character sets as it reads the row), and
//! [`ToSql`] writes a parameter's type and value straight into the
//! connection's buffers. Neither allocates, but for owned results such as
//! `String` and `Vec<u8>`.

use crate::error::{Error, Result};
use crate::proto::types as ty;
use crate::proto::{CS_AL16UTF16, CS_AL32UTF8, CS_UTF8, put_clr, put_ub};
use std::fmt;

pub use crate::proto::types;

/// A column's type, as the server described it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TypeInfo {
    pub(crate) ty: u8,
    /// 1 for the database character set, 2 for the national one.
    pub(crate) csfrm: u8,
    pub(crate) charset: u16,
    pub(crate) precision: u8,
    pub(crate) scale: i8,
    pub(crate) size: u32,
}

impl TypeInfo {
    /// The Oracle type code; see [`types`].
    pub fn type_code(&self) -> u8 {
        self.ty
    }
    /// A `NUMBER`'s precision, or a timestamp's fractional digits.
    pub fn precision(&self) -> u8 {
        self.precision
    }
    /// A `NUMBER`'s scale: -127 for a `FLOAT`.
    pub fn scale(&self) -> i8 {
        self.scale
    }
    /// The longest value in bytes, for the types that have one.
    pub fn size(&self) -> u32 {
        self.size
    }
    /// Whether the column holds text in the national character set:
    /// `NVARCHAR2`, `NCHAR`, `NCLOB`.
    pub fn is_national(&self) -> bool {
        self.csfrm == 2
    }
    /// The type as SQL names it.
    pub fn type_name(&self) -> &'static str {
        let n = self.csfrm == 2;
        match self.ty {
            ty::VARCHAR if n => "NVARCHAR2",
            ty::VARCHAR => "VARCHAR2",
            ty::CHAR if n => "NCHAR",
            ty::CHAR => "CHAR",
            ty::NUMBER if self.scale == -127 && self.precision != 0 => "FLOAT",
            ty::NUMBER => "NUMBER",
            ty::BINARY_INTEGER => "BINARY_INTEGER",
            ty::LONG => "LONG",
            ty::ROWID => "ROWID",
            ty::UROWID => "UROWID",
            ty::DATE => "DATE",
            ty::RAW => "RAW",
            ty::LONG_RAW => "LONG RAW",
            ty::BINARY_FLOAT => "BINARY_FLOAT",
            ty::BINARY_DOUBLE => "BINARY_DOUBLE",
            ty::CLOB if n => "NCLOB",
            ty::CLOB => "CLOB",
            ty::BLOB => "BLOB",
            ty::BFILE => "BFILE",
            ty::JSON => "JSON",
            ty::VECTOR => "VECTOR",
            ty::TIMESTAMP | 187 => "TIMESTAMP",
            ty::TIMESTAMP_TZ | 188 => "TIMESTAMP WITH TIME ZONE",
            ty::TIMESTAMP_LTZ | 232 => "TIMESTAMP WITH LOCAL TIME ZONE",
            ty::INTERVAL_YM | 189 => "INTERVAL YEAR TO MONTH",
            ty::INTERVAL_DS | 190 => "INTERVAL DAY TO SECOND",
            ty::BOOLEAN => "BOOLEAN",
            ty::OBJECT => "OBJECT",
            ty::CURSOR => "REF CURSOR",
            ty::LONG_VARCHAR => "LONG VARCHAR",
            ty::LONG_VARRAW => "LONG VARRAW",
            _ => "UNKNOWN",
        }
    }

    /// Whether values of the type are text.
    pub(crate) fn is_text(&self) -> bool {
        matches!(self.ty, ty::VARCHAR | ty::CHAR | ty::LONG | ty::CLOB | ty::LONG_VARCHAR | ty::VECTOR | ty::JSON)
    }

    /// Whether text of the type arrives in a character set other than
    /// UTF-8, and is converted as the row is read.
    pub(crate) fn needs_conversion(&self) -> bool {
        self.is_text() && !matches!(self.charset, CS_AL32UTF8 | CS_UTF8 | 0)
    }
}

// ---- the traits -------------------------------------------------------------

/// What a parameter's encoding depends on.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct BindCtx {
    pub(crate) charset: u16,
    pub(crate) max_varchar: u32,
    pub(crate) max_raw: u32,
    pub(crate) big_chunks: bool,
    pub(crate) ttc: u8,
    /// Zoned timestamps go in local time, for a server whose time zone file
    /// is not the client's.
    pub(crate) tz_local: bool,
}

/// Where a parameter is written: its type into the statement's bind
/// descriptions, its value into the row of values, both buffers the
/// connection reuses.
pub struct Param<'a> {
    pub(crate) meta: &'a mut Vec<u8>,
    pub(crate) kinds: &'a mut Vec<(u8, u8)>,
    pub(crate) vals: &'a mut Vec<u8>,
    /// Values of `LONG` types, which go after all the others.
    pub(crate) longs: &'a mut Vec<u8>,
    pub(crate) ctx: BindCtx,
}

impl Param<'_> {
    /// Writes a bind description: type, flags, the longest value, and for
    /// text its character set.
    #[inline]
    fn describe(&mut self, typ: u8, max_len: u32, text: bool) {
        self.kinds.push((typ, u8::from(text)));
        let m = &mut *self.meta;
        m.extend_from_slice(&[typ, 3, 0, 0]);
        put_ub(m, max_len as u64);
        m.push(0); // array length
        put_ub(m, if text { 16 } else { 0 }); // continuation flags
        m.push(0); // no type OID
        m.push(0); // version
        if text {
            put_ub(m, self.ctx.charset as u64);
            m.push(1); // the database character set
            put_ub(m, max_len as u64);
        } else {
            m.extend_from_slice(&[0, 0, 0]);
        }
        if self.ctx.ttc >= 8 {
            m.push(0);
        }
    }

    /// An object or collection of type `t`, or NULL of it: its type's OID
    /// and version in the description, and its pickled image as the value.
    pub(crate) fn object(
        &mut self,
        t: &crate::object::ObjectType,
        value: Option<&crate::object::Object>,
    ) -> Result<()> {
        if t.oid.is_empty() {
            return Err(Error::Unsupported("an object type described without its OID: get it with Conn::object_type"));
        }
        if t.oid.len() > 64 {
            return Err(Error::Protocol("an object type OID too long"));
        }
        // Packed past the LONG values first, so that its length is known,
        // then framed into the values; nothing allocates once warm.
        let scratch = self.longs.len();
        let ctx = crate::object::PackCtx { charset: self.ctx.charset };
        if let Some(o) = value {
            if let Err(e) = o.pack(ctx, self.longs) {
                self.longs.truncate(scratch);
                return Err(e);
            }
        }
        self.kinds.push((ty::OBJECT, 0));
        let m = &mut *self.meta;
        m.extend_from_slice(&[ty::OBJECT, 3, 0, 0]);
        put_ub(m, 0); // the longest value
        m.push(0); // array length
        put_ub(m, 0); // continuation flags
        put_ub(m, t.oid.len() as u64);
        put_clr(m, &t.oid, self.ctx.big_chunks);
        put_ub(m, u64::from(t.version));
        m.extend_from_slice(&[0, 0, 0]);
        if self.ctx.ttc >= 8 {
            m.push(0);
        }
        let v = &mut *self.vals;
        match value {
            Some(_) => {
                let image = self.longs.get(scratch..).unwrap_or_default();
                // The TOID: its length twice, then the bytes.
                let toid_len = 20 + t.oid.len();
                put_ub(v, toid_len as u64);
                v.push(toid_len as u8);
                crate::object::put_toid(t, v);
                put_ub(v, 0); // no OID of its own
                put_ub(v, 0); // snapshot
                put_ub(v, 0); // version
                put_ub(v, image.len() as u64);
                put_ub(v, 1); // top level
                put_clr(v, image, self.ctx.big_chunks);
                self.longs.truncate(scratch);
            }
            None => {
                for _ in 0..5 {
                    v.push(0);
                }
                put_ub(v, 1); // top level
            }
        }
        Ok(())
    }

    /// A value of a type other than text and raw bytes.
    #[inline]
    fn fixed(&mut self, typ: u8, max_len: u32, value: &[u8]) {
        self.describe(typ, max_len, false);
        put_clr(self.vals, value, self.ctx.big_chunks);
    }

    /// NULL of a type.
    #[inline]
    fn null(&mut self, typ: u8, max_len: u32, text: bool) {
        self.describe(typ, max_len, text);
        self.vals.push(0);
    }

    /// Text, which goes as `VARCHAR2` up to the longest the server takes and
    /// as a `LONG` past it.
    fn text(&mut self, s: &str) {
        let max = self.ctx.max_varchar;
        let utf8 = matches!(self.ctx.charset, CS_AL32UTF8 | CS_UTF8);
        let len = if utf8 { s.len() } else { encoded_len(s, self.ctx.charset) };
        let long = len > max as usize;
        let typ = if long { ty::LONG_VARCHAR } else { ty::VARCHAR };
        self.describe(typ, if long { 0x7fff_ffff } else { max }, true);
        let out = if long { &mut *self.longs } else { &mut *self.vals };
        if utf8 {
            put_clr(out, s.as_bytes(), self.ctx.big_chunks);
        } else {
            // Encoded in place after a length the size of the result.
            let mut tmp = Vec::new();
            encode_text(s, self.ctx.charset, &mut tmp);
            put_clr(out, &tmp, self.ctx.big_chunks);
        }
    }

    /// Raw bytes, as `RAW` up to the longest the server takes and as `LONG
    /// RAW` past it.
    fn raw(&mut self, b: &[u8]) {
        let max = self.ctx.max_raw;
        if b.len() > max as usize {
            self.describe(ty::LONG_RAW, 0x7fff_ffff, false);
            put_clr(self.longs, b, self.ctx.big_chunks);
        } else {
            self.describe(ty::RAW, max, false);
            put_clr(self.vals, b, self.ctx.big_chunks);
        }
    }
}

/// A value that can be sent as a parameter.
///
/// `to_sql` writes the parameter's type and its value straight into the
/// connection's buffers. Sending a value never allocates once the buffers
/// have grown to fit.
pub trait ToSql {
    /// Writes the value.
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()>;
    /// Writes NULL of this type, for `None`.
    fn to_null(p: &mut Param<'_>) -> Result<()>
    where
        Self: Sized,
    {
        let max = p.ctx.max_varchar;
        p.null(ty::VARCHAR, max, true);
        Ok(())
    }
}

/// An OUT bind of a PL/SQL block, of the type `T` its value is read as:
/// sent as NULL of `T`'s type, its value read back by
/// [`Conn::call`](crate::Conn::call). An IN OUT bind is the value itself.
///
/// ```no_run
/// # fn f(c: &mut dbio_oracle::Conn) -> dbio_oracle::Result<()> {
/// use dbio_oracle::Out;
/// let row = c.call("BEGIN :1 := UPPER(:2); :3 := :3 * 2; END;", &(Out::<String>::new(), "abc", 21i64))?;
/// let (s, n): (String, i64) = (row.get(0)?, row.get(1)?);
/// # Ok(()) }
/// ```
pub struct Out<T>(std::marker::PhantomData<fn() -> T>);

impl<T> Out<T> {
    /// An OUT bind read as `T`.
    pub fn new() -> Self {
        Out(std::marker::PhantomData)
    }
}

impl<T> Default for Out<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for Out<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Out<T> {}

impl<T> std::fmt::Debug for Out<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Out<{}>", std::any::type_name::<T>())
    }
}

impl<T: ToSql> ToSql for Out<T> {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        T::to_null(p)
    }
}

/// A cursor a statement opened and handed back: a `REF CURSOR` OUT bind
/// (`Out::<RefCursor>::new()`, read from [`Conn::call`](crate::Conn::call)'s
/// row) or an implicit result (`DBMS_SQL.RETURN_RESULT`, from
/// [`Conn::implicit_results`](crate::Conn::implicit_results)). Its rows are
/// read with [`Conn::cursor_rows`](crate::Conn::cursor_rows) before the
/// connection runs another statement; the cursors not read are closed then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RefCursor {
    pub(crate) idx: u32,
    pub(crate) epoch: u32,
}

impl ToSql for RefCursor {
    fn to_sql(&self, _: &mut Param<'_>) -> Result<()> {
        Err(Error::Unsupported("a REF CURSOR as an IN bind"))
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.null(ty::CURSOR, 1, false);
        Ok(())
    }
}

impl FromSql<'_> for RefCursor {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match (t.ty, raw) {
            (ty::CURSOR, &[a, b, c, d, e, f, g, h]) => {
                Ok(RefCursor { idx: u32::from_le_bytes([a, b, c, d]), epoch: u32::from_le_bytes([e, f, g, h]) })
            }
            _ => Err(wrong::<Self>(t)),
        }
    }
}

/// A value that can be read from a column.
///
/// `'a` is the lifetime of the row, so `&str` and `&[u8]` borrow the bytes
/// received and copy nothing.
pub trait FromSql<'a>: Sized {
    /// Decodes a non-NULL value of type `t`. Text is UTF-8 here, already
    /// converted from the column's character set.
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self>;
    /// Decodes NULL. Only `Option` accepts it.
    fn from_null(t: &TypeInfo) -> Result<Self> {
        Err(Error::conversion(t.ty, std::any::type_name::<Self>(), "NULL into a type that cannot hold it"))
    }
}

#[cold]
fn wrong<T>(t: &TypeInfo) -> Error {
    Error::conversion(t.ty, std::any::type_name::<T>(), "incompatible types")
}

#[cold]
fn bad<T>(t: &TypeInfo, reason: &'static str) -> Error {
    Error::conversion(t.ty, std::any::type_name::<T>(), reason)
}

impl<T: ToSql> ToSql for Option<T> {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        match self {
            Some(v) => v.to_sql(p),
            None => T::to_null(p),
        }
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        T::to_null(p)
    }
}

impl<'a, T: FromSql<'a>> FromSql<'a> for Option<T> {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        T::from_sql(t, raw).map(Some)
    }
    #[inline]
    fn from_null(_: &TypeInfo) -> Result<Self> {
        Ok(None)
    }
}

impl<T: ToSql + ?Sized> ToSql for &T {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        (**self).to_sql(p)
    }
}

impl<T: ToSql + ?Sized> ToSql for Box<T> {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        (**self).to_sql(p)
    }
}

// ---- numbers ----------------------------------------------------------------

/// An Oracle `NUMBER`, exactly as it is stored: up to 40 significant
/// decimal digits. It converts to and from text, integers and floats, and
/// is `Copy`, with nothing allocated.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Number {
    len: u8,
    b: [u8; 22],
}

/// A NUMBER's sign (negative), base-100 digits, their count and the power
/// of 100 of the first.
type Digits = (bool, [u8; 20], usize, i32);

impl Number {
    /// Zero.
    pub const ZERO: Number =
        Number { len: 1, b: [0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0] };

    /// The bytes as Oracle stores them.
    pub fn as_bytes(&self) -> &[u8] {
        self.b.get(..self.len as usize).unwrap_or_default()
    }

    /// From the bytes Oracle stores, checked.
    pub fn from_bytes(b: &[u8]) -> Option<Number> {
        let mut n = Number { len: 0, b: [0; 22] };
        n.b.get_mut(..b.len())?.copy_from_slice(b);
        n.len = b.len() as u8;
        n.digits().ok()?;
        Some(n)
    }

    /// The sign, the base-100 digits (each 0 to 99) and the power of 100 of
    /// the first; `None` for zero.
    fn digits(&self) -> std::result::Result<Option<Digits>, &'static str> {
        let b = self.as_bytes();
        let (&head, rest) = b.split_first().ok_or("an empty NUMBER")?;
        if head == 0x80 && rest.is_empty() {
            return Ok(None);
        }
        let positive = head & 0x80 != 0;
        let mut digits = rest;
        let exp = if positive {
            if head == 0xff && digits == [0x65] {
                return Err("NUMBER is +infinity");
            }
            head as i32 - 193
        } else {
            if head == 0 && digits.is_empty() {
                return Err("NUMBER is -infinity");
            }
            if let [d @ .., 102] = digits {
                digits = d;
            }
            62 - head as i32
        };
        if digits.is_empty() {
            return Ok(None);
        }
        if digits.len() > 20 {
            return Err("a NUMBER with more than 20 base-100 digits");
        }
        let mut out = [0u8; 20];
        for (o, &d) in out.iter_mut().zip(digits) {
            let v = if positive { d as i32 - 1 } else { 101 - d as i32 };
            if !(0..=99).contains(&v) {
                return Err("a NUMBER digit out of range");
            }
            *o = v as u8;
        }
        if out.first() == Some(&0) {
            return Err("a NUMBER that is not normalized");
        }
        Ok(Some((!positive, out, digits.len(), exp)))
    }

    /// Encodes `digits` (ASCII, no sign) with the decimal point after
    /// `point` of them.
    fn encode(neg: bool, digits: &[u8], point: i32) -> std::result::Result<Number, &'static str> {
        let lead = digits.iter().take_while(|&&c| c == b'0').count();
        let digits = digits.get(lead..).unwrap_or_default();
        let trail = digits.iter().rev().take_while(|&&c| c == b'0').count();
        let digits = digits.get(..digits.len() - trail).unwrap_or_default();
        let mut point = point - lead as i32;
        if digits.is_empty() {
            return Ok(Number::ZERO);
        }
        // Base-100 pairs: the point must fall between them.
        let mut pairs = [0u8; 42];
        let mut n = 0;
        if point.rem_euclid(2) != 0 {
            pairs = [b'0'; 42];
            n = 1;
            point += 1;
        }
        if digits.len() + n > 40 {
            return Err("more significant digits than NUMBER keeps (40)");
        }
        pairs.get_mut(n..n + digits.len()).ok_or("too many digits")?.copy_from_slice(digits);
        n += digits.len();
        if n % 2 != 0 {
            *pairs.get_mut(n).ok_or("too many digits")? = b'0';
            n += 1;
        }
        let exp = point.div_euclid(2) - 1;
        if !(-65..=62).contains(&exp) {
            return Err("a number out of NUMBER's range");
        }
        let mut out = Number { len: 1, b: [0; 22] };
        let mut len = 1;
        for p in pairs.get(..n).unwrap_or_default().chunks_exact(2) {
            let &[a, b] = p else { break };
            let v = (a - b'0') * 10 + (b - b'0');
            *out.b.get_mut(len).ok_or("too many digits")? = if neg { 101 - v } else { v + 1 };
            len += 1;
        }
        if neg {
            out.b[0] = (62 - exp) as u8;
            if len < 21 {
                *out.b.get_mut(len).ok_or("too many digits")? = 102;
                len += 1;
            }
        } else {
            out.b[0] = (193 + exp) as u8;
        }
        out.len = len as u8;
        Ok(out)
    }

    /// From an integer.
    pub fn from_i128(v: i128) -> Number {
        let mut buf = [0u8; 40];
        let mut i = buf.len();
        let mut u = v.unsigned_abs();
        while let Some(d) = i.checked_sub(1).and_then(|j| buf.get_mut(j)) {
            *d = b'0' + (u % 10) as u8;
            i -= 1;
            u /= 10;
            if u == 0 {
                break;
            }
        }
        let digits = buf.get(i..).unwrap_or_default();
        // 39 digits at most: always within NUMBER's range.
        Number::encode(v < 0, digits, digits.len() as i32).unwrap_or(Number::ZERO)
    }

    /// From a float, by its shortest decimal form; `None` for NaN and the
    /// infinities, which `NUMBER` cannot hold.
    pub fn from_f64(v: f64) -> Option<Number> {
        if !v.is_finite() {
            return None;
        }
        let mut s = StackStr::<40>::new();
        fmt::Write::write_fmt(&mut s, format_args!("{:e}", v)).ok()?;
        s.as_str().parse().ok()
    }

    /// As an integer, if it is a whole number in range.
    pub fn to_i128(&self) -> Option<i128> {
        let Ok(Some((neg, d, n, exp))) = self.digits() else {
            return self.digits().ok().map(|_| 0);
        };
        if exp < 0 || n as i32 > exp + 1 {
            return None;
        }
        let mut v: i128 = 0;
        for i in 0..=exp {
            let digit = if (i as usize) < n { d.get(i as usize).copied().unwrap_or(0) } else { 0 } as i128;
            v = v.checked_mul(100)?.checked_add(digit)?;
        }
        Some(if neg { -v } else { v })
    }

    /// As an `i64`, if it is a whole number in range.
    pub fn to_i64(&self) -> Option<i64> {
        self.to_i128().and_then(|v| i64::try_from(v).ok())
    }

    /// As the nearest float.
    pub fn to_f64(&self) -> f64 {
        let Ok(Some((neg, d, n, exp))) = self.digits() else { return 0.0 };
        let mut s = StackStr::<64>::new();
        if neg {
            s.push(b'-');
        }
        for &x in d.get(..n).unwrap_or_default() {
            s.push(b'0' + x / 10);
            s.push(b'0' + x % 10);
        }
        s.push(b'e');
        let _ = fmt::Write::write_fmt(&mut s, format_args!("{}", 2 * (exp - n as i32 + 1)));
        s.as_str().parse().unwrap_or(0.0)
    }
}

impl Default for Number {
    fn default() -> Self {
        Number::ZERO
    }
}

impl fmt::Display for Number {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Ok(Some((neg, d, n, exp))) = self.digits() else {
            return f.write_str(if self.digits().is_ok() { "0" } else { "NaN" });
        };
        let d = d.get(..n).unwrap_or_default();
        let mut s = StackStr::<192>::new();
        if neg {
            s.push(b'-');
        }
        // The integer part: pairs 0..=exp.
        if exp < 0 {
            s.push(b'0');
        } else {
            for i in 0..=exp as usize {
                let p = d.get(i).copied().unwrap_or(0);
                if i == 0 {
                    if p >= 10 {
                        s.push(b'0' + p / 10);
                    }
                    s.push(b'0' + p % 10);
                } else {
                    s.push(b'0' + p / 10);
                    s.push(b'0' + p % 10);
                }
            }
        }
        // The fraction: zero pairs up to the first digit, then the rest.
        let first = (exp + 1).max(0) as usize;
        if first < n || exp < -1 {
            s.push(b'.');
            for _ in 0..(-exp - 1).max(0) {
                s.push(b'0');
                s.push(b'0');
            }
            for &p in d.get(first..).unwrap_or_default() {
                s.push(b'0' + p / 10);
                s.push(b'0' + p % 10);
            }
            s.trim_end(b'0');
        }
        f.pad(s.as_str())
    }
}

impl fmt::Debug for Number {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Number({self})")
    }
}

impl std::str::FromStr for Number {
    type Err = Error;
    /// Decimal text with an optional sign and exponent: `-12.5`, `1e-3`.
    fn from_str(s: &str) -> Result<Number> {
        let invalid = || Error::conversion(ty::NUMBER, "Number", "not a number");
        let s = s.trim();
        let (neg, s) = match s.as_bytes().first() {
            Some(b'-') => (true, s.get(1..).unwrap_or_default()),
            Some(b'+') => (false, s.get(1..).unwrap_or_default()),
            _ => (false, s),
        };
        let (mantissa, exp10) = match s.find(['e', 'E']) {
            Some(i) => {
                let e: i32 = s.get(i + 1..).unwrap_or_default().parse().map_err(|_| invalid())?;
                (s.get(..i).unwrap_or_default(), e)
            }
            None => (s, 0),
        };
        let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        if int.is_empty() && frac.is_empty() {
            return Err(invalid());
        }
        if !int.bytes().chain(frac.bytes()).all(|c| c.is_ascii_digit()) {
            return Err(invalid());
        }
        if int.len() + frac.len() > 256 {
            return Err(invalid());
        }
        let mut digits = [0u8; 256];
        for (d, c) in digits.iter_mut().zip(int.bytes().chain(frac.bytes())) {
            *d = c;
        }
        let point = (int.len() as i32).checked_add(exp10).ok_or_else(invalid)?;
        Number::encode(neg, digits.get(..int.len() + frac.len()).unwrap_or_default(), point)
            .map_err(|reason| Error::conversion(ty::NUMBER, "Number", reason))
    }
}

/// A short string on the stack.
struct StackStr<const N: usize> {
    b: [u8; N],
    n: usize,
}

impl<const N: usize> StackStr<N> {
    fn new() -> Self {
        Self { b: [0; N], n: 0 }
    }
    fn push(&mut self, c: u8) {
        if let Some(x) = self.b.get_mut(self.n) {
            *x = c;
            self.n += 1;
        }
    }
    fn trim_end(&mut self, c: u8) {
        while self.n > 0 && self.b.get(self.n - 1) == Some(&c) {
            self.n -= 1;
        }
    }
    fn as_str(&self) -> &str {
        std::str::from_utf8(self.b.get(..self.n).unwrap_or_default()).unwrap_or_default()
    }
}

impl<const N: usize> fmt::Write for StackStr<N> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let end = self.n + s.len();
        self.b.get_mut(self.n..end).ok_or(fmt::Error)?.copy_from_slice(s.as_bytes());
        self.n = end;
        Ok(())
    }
}

impl ToSql for Number {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.fixed(ty::NUMBER, 22, self.as_bytes());
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.null(ty::NUMBER, 22, false);
        Ok(())
    }
}

/// A number from a column: `NUMBER`, a binary float or double, or text.
/// A NUMBER's bytes as a whole number, read straight from its base-100
/// digits.
#[inline]
fn whole_number(raw: &[u8]) -> std::result::Result<i128, &'static str> {
    let (&head, rest) = raw.split_first().ok_or("an empty NUMBER")?;
    if head == 0x80 && rest.is_empty() {
        return Ok(0);
    }
    if rest.len() > 21 {
        return Err("a malformed NUMBER");
    }
    let positive = head & 0x80 != 0;
    let (exp, digits) = if positive {
        if head == 0xff && rest == [0x65] {
            return Err("NUMBER is +infinity");
        }
        (head as i32 - 193, rest)
    } else {
        if head == 0 && rest.is_empty() {
            return Err("NUMBER is -infinity");
        }
        (62 - head as i32, rest.strip_suffix(&[102]).unwrap_or(rest))
    };
    if digits.is_empty() || digits.len() > 20 {
        return Err("a malformed NUMBER");
    }
    if exp < 0 || digits.len() as i32 > exp + 1 || exp > 19 {
        return Err("not a whole number in range");
    }
    let mut v: i128 = 0;
    for &d in digits {
        let x = if positive { d as i32 - 1 } else { 101 - d as i32 };
        if !(0..=99).contains(&x) {
            return Err("a NUMBER digit out of range");
        }
        v = v.checked_mul(100).and_then(|v| v.checked_add(x as i128)).ok_or("not a whole number in range")?;
    }
    if digits.first().is_some_and(|&d| d == if positive { 1 } else { 101 }) {
        return Err("a NUMBER that is not normalized");
    }
    for _ in digits.len() as i32..=exp {
        v = v.checked_mul(100).ok_or("not a whole number in range")?;
    }
    Ok(if positive { v } else { -v })
}

fn number_of<T>(t: &TypeInfo, raw: &[u8]) -> Result<Number> {
    match t.ty {
        ty::NUMBER | ty::BINARY_INTEGER => Number::from_bytes(raw).ok_or_else(|| bad::<T>(t, "a malformed NUMBER")),
        ty::BINARY_DOUBLE => {
            Number::from_f64(binary_double(raw).ok_or_else(|| bad::<T>(t, "a malformed BINARY_DOUBLE"))?)
                .ok_or_else(|| bad::<T>(t, "NaN or infinity"))
        }
        ty::BINARY_FLOAT => {
            Number::from_f64(binary_float(raw).ok_or_else(|| bad::<T>(t, "a malformed BINARY_FLOAT"))? as f64)
                .ok_or_else(|| bad::<T>(t, "NaN or infinity"))
        }
        _ if t.is_text() => std::str::from_utf8(raw)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| bad::<T>(t, "text that is not a number")),
        _ => Err(wrong::<T>(t)),
    }
}

impl FromSql<'_> for Number {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        number_of::<Self>(t, raw)
    }
}

macro_rules! int_types {
    ($($t:ty),*) => {$(
        impl ToSql for $t {
            #[inline]
            fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
                Number::from_i128(*self as i128).to_sql(p)
            }
            fn to_null(p: &mut Param<'_>) -> Result<()> {
                Number::to_null(p)
            }
        }

        impl FromSql<'_> for $t {
            #[inline]
            fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
                if t.ty == ty::BOOLEAN {
                    return Ok(bool_of(raw) as $t);
                }
                let v = if t.ty == ty::NUMBER || t.ty == ty::BINARY_INTEGER {
                    whole_number(raw).map_err(|e| bad::<Self>(t, e))?
                } else {
                    number_of::<Self>(t, raw)?.to_i128().ok_or_else(|| bad::<Self>(t, "not a whole number in range"))?
                };
                <$t>::try_from(v).map_err(|_| bad::<Self>(t, "out of range"))
            }
        }
    )*};
}
int_types!(i8, i16, i32, i64, i128, u8, u16, u32, u64, isize, usize);

impl ToSql for u128 {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        let v = i128::try_from(*self)
            .map_err(|_| Error::conversion(ty::NUMBER, "u128", "more digits than NUMBER keeps"))?;
        Number::from_i128(v).to_sql(p)
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        Number::to_null(p)
    }
}

impl ToSql for f64 {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        match Number::from_f64(*self) {
            Some(n) => n.to_sql(p),
            // NaN and the infinities, which only BINARY_DOUBLE holds.
            None => {
                p.fixed(ty::BINARY_DOUBLE, 8, &encode_binary_double(*self));
                Ok(())
            }
        }
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        Number::to_null(p)
    }
}

impl ToSql for f32 {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        // The shortest decimal of the f32 itself, not of its f64 widening.
        let mut s = StackStr::<40>::new();
        let _ = fmt::Write::write_fmt(&mut s, format_args!("{:e}", self));
        match s.as_str().parse::<Number>() {
            Ok(n) if self.is_finite() => n.to_sql(p),
            _ => (*self as f64).to_sql(p),
        }
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        Number::to_null(p)
    }
}

impl FromSql<'_> for f64 {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.ty {
            ty::BINARY_DOUBLE => binary_double(raw).ok_or_else(|| bad::<Self>(t, "a malformed BINARY_DOUBLE")),
            ty::BINARY_FLOAT => {
                binary_float(raw).map(f64::from).ok_or_else(|| bad::<Self>(t, "a malformed BINARY_FLOAT"))
            }
            _ => number_of::<Self>(t, raw).map(|n| n.to_f64()),
        }
    }
}

impl FromSql<'_> for f32 {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.ty {
            ty::BINARY_FLOAT => binary_float(raw).ok_or_else(|| bad::<Self>(t, "a malformed BINARY_FLOAT")),
            _ => f64::from_sql(t, raw).map(|v| v as f32),
        }
    }
}

/// Decodes BINARY_DOUBLE's order-preserving bytes.
pub(crate) fn binary_double(b: &[u8]) -> Option<f64> {
    let mut a: [u8; 8] = b.try_into().ok()?;
    if a[0] & 0x80 != 0 {
        a[0] &= 0x7f;
    } else {
        a = a.map(|x| !x);
    }
    Some(f64::from_bits(u64::from_be_bytes(a)))
}

pub(crate) fn binary_float(b: &[u8]) -> Option<f32> {
    let mut a: [u8; 4] = b.try_into().ok()?;
    if a[0] & 0x80 != 0 {
        a[0] &= 0x7f;
    } else {
        a = a.map(|x| !x);
    }
    Some(f32::from_bits(u32::from_be_bytes(a)))
}

pub(crate) fn encode_binary_float(f: f32) -> [u8; 4] {
    let mut b = f.to_bits().to_be_bytes();
    if b[0] & 0x80 == 0 {
        b[0] |= 0x80;
    } else {
        b = b.map(|x| !x);
    }
    b
}

pub(crate) fn encode_binary_double(f: f64) -> [u8; 8] {
    let mut b = f.to_bits().to_be_bytes();
    if b[0] & 0x80 == 0 {
        b[0] |= 0x80;
    } else {
        b = b.map(|x| !x);
    }
    b
}

// ---- booleans -----------------------------------------------------------------

fn bool_of(raw: &[u8]) -> bool {
    raw.last().is_some_and(|&b| b != 0)
}

impl ToSql for bool {
    /// As the `NUMBER` 1 or 0, which a `BOOLEAN` column takes too.
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        Number::from_i128(*self as i128).to_sql(p)
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        Number::to_null(p)
    }
}

impl FromSql<'_> for bool {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.ty {
            ty::BOOLEAN => Ok(bool_of(raw)),
            _ if t.is_text() => match raw {
                b"1" | b"Y" | b"y" | b"T" | b"t" | b"TRUE" | b"true" => Ok(true),
                b"0" | b"N" | b"n" | b"F" | b"f" | b"FALSE" | b"false" => Ok(false),
                _ => Err(bad::<Self>(t, "text that is not a boolean")),
            },
            _ => number_of::<Self>(t, raw).map(|n| n != Number::ZERO),
        }
    }
}

// ---- text and bytes -------------------------------------------------------------

impl ToSql for str {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.text(self);
        Ok(())
    }
}

impl ToSql for String {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.text(self);
        Ok(())
    }
}

impl<'a> FromSql<'a> for &'a str {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        if !t.is_text() && !matches!(t.ty, ty::ROWID | ty::UROWID) {
            return Err(wrong::<Self>(t));
        }
        std::str::from_utf8(raw).map_err(|_| bad::<Self>(t, "text that is not UTF-8"))
    }
}

impl FromSql<'_> for String {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        if t.is_text() || matches!(t.ty, ty::ROWID | ty::UROWID) {
            return Ok(String::from_utf8_lossy(raw).into_owned());
        }
        let mut s = String::new();
        use std::fmt::Write;
        let _ = match t.ty {
            ty::NUMBER | ty::BINARY_INTEGER | ty::BINARY_DOUBLE | ty::BINARY_FLOAT => {
                write!(s, "{}", number_of::<Self>(t, raw)?)
            }
            ty::DATE | ty::TIMESTAMP | ty::TIMESTAMP_LTZ | 187 | 232 => write!(s, "{}", Timestamp::from_sql(t, raw)?),
            ty::TIMESTAMP_TZ | 188 => write!(s, "{}", TimestampTz::from_sql(t, raw)?),
            ty::INTERVAL_DS | 190 => write!(s, "{}", IntervalDs::from_sql(t, raw)?),
            ty::INTERVAL_YM | 189 => write!(s, "{}", IntervalYm::from_sql(t, raw)?),
            ty::BOOLEAN => write!(s, "{}", bool_of(raw)),
            _ => return Err(wrong::<Self>(t)),
        };
        Ok(s)
    }
}

impl ToSql for [u8] {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.raw(self);
        Ok(())
    }
}

impl ToSql for Vec<u8> {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.raw(self);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        let max = p.ctx.max_raw;
        p.null(ty::RAW, max, false);
        Ok(())
    }
}

impl<const N: usize> ToSql for [u8; N] {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.raw(self);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        Vec::<u8>::to_null(p)
    }
}

impl<'a> FromSql<'a> for &'a [u8] {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        match t.ty {
            ty::RAW | ty::LONG_RAW | ty::BLOB | ty::LONG_VARRAW => Ok(raw),
            _ if t.is_text() => Ok(raw),
            _ => Err(wrong::<Self>(t)),
        }
    }
}

impl FromSql<'_> for Vec<u8> {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        <&[u8]>::from_sql(t, raw).map(<[u8]>::to_vec)
    }
}

/// The length of `s` in a single-byte character set.
fn encoded_len(s: &str, charset: u16) -> usize {
    if charset == CS_AL16UTF16 { s.encode_utf16().count() * 2 } else { s.chars().count() }
}

/// Encodes UTF-8 text into a character set other than UTF-8.
pub(crate) fn encode_text(s: &str, charset: u16, out: &mut Vec<u8>) {
    match charset {
        CS_AL16UTF16 => {
            for u in s.encode_utf16() {
                out.extend_from_slice(&u.to_be_bytes());
            }
        }
        crate::proto::CS_WE8MSWIN1252 => {
            for c in s.chars() {
                let b = match c as u32 {
                    v @ (0..0x80 | 0xa0..0x100) => v as u8,
                    _ => CP1252.iter().position(|&x| x == c as u16).map_or(b'?', |i| 0x80 + i as u8),
                };
                out.push(b);
            }
        }
        crate::proto::CS_WE8ISO8859P1 => out.extend(s.chars().map(|c| if (c as u32) < 0x100 { c as u8 } else { b'?' })),
        _ => out.extend(s.chars().map(|c| if c.is_ascii() { c as u8 } else { b'?' })),
    }
}

/// Converts text in a character set other than UTF-8 to UTF-8, appending
/// it to `out`. Returns false for a character set the driver does not read.
pub(crate) fn decode_text(b: &[u8], charset: u16, out: &mut Vec<u8>) -> bool {
    match charset {
        CS_AL16UTF16 | crate::proto::CS_AL16UTF16LE => {
            let le = charset == crate::proto::CS_AL16UTF16LE;
            let units = b.chunks_exact(2).map(|p| {
                let a = [p.first().copied().unwrap_or(0), p.get(1).copied().unwrap_or(0)];
                if le { u16::from_le_bytes(a) } else { u16::from_be_bytes(a) }
            });
            let mut tmp = [0u8; 4];
            out.reserve(b.len());
            for c in char::decode_utf16(units) {
                out.extend_from_slice(c.unwrap_or(char::REPLACEMENT_CHARACTER).encode_utf8(&mut tmp).as_bytes());
            }
            true
        }
        crate::proto::CS_US7ASCII | crate::proto::CS_WE8ISO8859P1 | crate::proto::CS_WE8MSWIN1252 => {
            let mut tmp = [0u8; 4];
            out.reserve(b.len());
            for &c in b {
                let ch = match c {
                    0x80..0xa0 if charset == crate::proto::CS_WE8MSWIN1252 => CP1252
                        .get((c - 0x80) as usize)
                        .and_then(|&u| char::from_u32(u as u32))
                        .unwrap_or(char::REPLACEMENT_CHARACTER),
                    _ => c as char,
                };
                out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
            }
            true
        }
        _ => false,
    }
}

const CP1252: [u16; 32] = [
    0x20ac, 0x81, 0x201a, 0x0192, 0x201e, 0x2026, 0x2020, 0x2021, 0x02c6, 0x2030, 0x0160, 0x2039, 0x0152, 0x8d, 0x017d,
    0x8f, 0x90, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014, 0x02dc, 0x2122, 0x0161, 0x203a, 0x0153, 0x9d,
    0x017e, 0x0178,
];

/// Renders a ROWID's parts in Oracle's base-64 text, 18 characters.
pub(crate) fn rowid_text(object: u64, file: u64, block: u64, slot: u64, out: &mut Vec<u8>) {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for (v, n) in [(object, 6), (file, 3), (block, 6), (slot, 3)] {
        for i in (0..n).rev() {
            out.push(ALPHABET.get(((v >> (6 * i)) & 0x3f) as usize).copied().unwrap_or(b'A'));
        }
    }
}

// ---- dates and times --------------------------------------------------------------

/// A date and time without a time zone: `DATE`, `TIMESTAMP`, and the
/// instant of a `TIMESTAMP WITH TIME ZONE` or `WITH LOCAL TIME ZONE` in UTC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    /// The year, negative before the common era.
    pub year: i16,
    /// 1 to 12.
    pub month: u8,
    /// 1 to 31.
    pub day: u8,
    /// 0 to 23.
    pub hour: u8,
    /// 0 to 59.
    pub minute: u8,
    /// 0 to 59.
    pub second: u8,
    /// 0 to 999,999,999.
    pub nanosecond: u32,
}

impl Timestamp {
    /// A date at midnight.
    pub fn date(year: i16, month: u8, day: u8) -> Self {
        Self { year, month, day, ..Default::default() }
    }

    /// A date and time.
    pub fn new(year: i16, month: u8, day: u8, hour: u8, minute: u8, second: u8, nanosecond: u32) -> Self {
        Self { year, month, day, hour, minute, second, nanosecond }
    }

    fn valid(&self) -> bool {
        (1..=12).contains(&self.month)
            && (1..=31).contains(&self.day)
            && self.hour < 24
            && self.minute < 60
            && self.second < 60
            && self.nanosecond < 1_000_000_000
            && (-4712..=9999).contains(&self.year)
    }

    /// Seconds since 1970-01-01 00:00:00, reading the fields as UTC.
    pub fn unix_seconds(&self) -> i64 {
        days_from_civil(self.year as i64, self.month as i64, self.day as i64) * 86400
            + self.hour as i64 * 3600
            + self.minute as i64 * 60
            + self.second as i64
    }

    /// The fields of `secs` seconds since 1970-01-01, in UTC.
    pub fn from_unix_seconds(secs: i64, nanosecond: u32) -> Self {
        let days = secs.div_euclid(86400);
        let rem = secs.rem_euclid(86400);
        let (y, m, d) = civil_from_days(days);
        Self {
            year: y as i16,
            month: m as u8,
            day: d as u8,
            hour: (rem / 3600) as u8,
            minute: (rem / 60 % 60) as u8,
            second: (rem % 60) as u8,
            nanosecond,
        }
    }

    /// The eleven bytes of a `TIMESTAMP`; `None` if a field is out of range.
    pub(crate) fn encoded(&self) -> Option<[u8; 11]> {
        if !self.valid() {
            return None;
        }
        let mut b = [0u8; 11];
        self.encode(&mut b);
        Some(b)
    }

    fn encode(&self, out: &mut [u8; 11]) {
        let y = self.year as i32;
        out[0] = (y.div_euclid(100) + 100) as u8;
        out[1] = (y.rem_euclid(100) + 100) as u8;
        out[2] = self.month;
        out[3] = self.day;
        out[4] = self.hour + 1;
        out[5] = self.minute + 1;
        out[6] = self.second + 1;
        out[7..11].copy_from_slice(&self.nanosecond.to_be_bytes());
    }

    pub(crate) fn decode(b: &[u8]) -> Option<Self> {
        let &[c, y, month, day, h, mi, s, ref rest @ ..] = b else { return None };
        let nanosecond = match rest {
            [a, b2, c2, d, ..] => u32::from_be_bytes([*a, *b2, *c2, *d]),
            _ => 0,
        };
        let t = Timestamp {
            year: ((c as i32 - 100) * 100 + y as i32 - 100) as i16,
            month,
            day,
            hour: h.wrapping_sub(1),
            minute: mi.wrapping_sub(1),
            second: s.wrapping_sub(1),
            nanosecond,
        };
        t.valid().then_some(t)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        )?;
        if self.nanosecond != 0 {
            let mut ns = self.nanosecond;
            let mut digits = 9;
            while ns.is_multiple_of(10) {
                ns /= 10;
                digits -= 1;
            }
            write!(f, ".{:0width$}", ns, width = digits)?;
        }
        Ok(())
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

impl ToSql for Timestamp {
    /// As a `TIMESTAMP`.
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if !self.valid() {
            return Err(Error::conversion(ty::TIMESTAMP, "Timestamp", "a field out of range"));
        }
        let mut b = [0u8; 11];
        self.encode(&mut b);
        p.fixed(ty::TIMESTAMP, 11, &b);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.null(ty::TIMESTAMP, 11, false);
        Ok(())
    }
}

impl FromSql<'_> for Timestamp {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.ty {
            ty::DATE | ty::TIMESTAMP | ty::TIMESTAMP_LTZ | 187 | 232 => {
                Timestamp::decode(raw).ok_or_else(|| bad::<Self>(t, "a malformed date"))
            }
            ty::TIMESTAMP_TZ | 188 => TimestampTz::from_sql(t, raw).map(|z| z.to_utc()),
            _ => Err(wrong::<Self>(t)),
        }
    }
}

/// A date and time at an offset from UTC: `TIMESTAMP WITH TIME ZONE`.
///
/// `local` is the wall-clock time at `offset_minutes` east of UTC. A value
/// stored in a named region, such as `Europe/Paris`, comes back as its
/// instant in UTC, with an offset of zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct TimestampTz {
    /// The wall-clock time.
    pub local: Timestamp,
    /// Minutes east of UTC.
    pub offset_minutes: i16,
}

impl TimestampTz {
    /// The instant in UTC.
    pub fn to_utc(&self) -> Timestamp {
        let secs = self.local.unix_seconds() - self.offset_minutes as i64 * 60;
        Timestamp::from_unix_seconds(secs, self.local.nanosecond)
    }

    /// The instant `utc` as seen at `offset_minutes` east of UTC.
    pub fn from_utc(utc: Timestamp, offset_minutes: i16) -> Self {
        let secs = utc.unix_seconds() + offset_minutes as i64 * 60;
        Self { local: Timestamp::from_unix_seconds(secs, utc.nanosecond), offset_minutes }
    }
}

impl fmt::Display for TimestampTz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (sign, m) = if self.offset_minutes < 0 {
            ('-', -(self.offset_minutes as i32))
        } else {
            ('+', self.offset_minutes as i32)
        };
        write!(f, "{} {}{:02}:{:02}", self.local, sign, m / 60, m % 60)
    }
}

impl TimestampTz {
    /// The thirteen bytes of a `TIMESTAMP WITH TIME ZONE`: UTC fields, or,
    /// for a server on another time zone file (`tz_local`), local ones
    /// marked as such.
    pub(crate) fn encode_tz(&self, tz_local: bool) -> Result<[u8; 13]> {
        if !self.local.valid() || !(-14 * 60..=14 * 60).contains(&self.offset_minutes) {
            return Err(Error::conversion(ty::TIMESTAMP_TZ, "TimestampTz", "a field out of range"));
        }
        let mut b = [0u8; 13];
        let mut f = [0u8; 11];
        if tz_local { self.local } else { self.to_utc() }.encode(&mut f);
        b[..11].copy_from_slice(&f);
        // Hours and minutes carry the offset's sign: -03:30 is -3 and -30.
        let off = self.offset_minutes as i32;
        b[11] = (off / 60 + 20) as u8 | if tz_local { 0x40 } else { 0 };
        b[12] = (off % 60 + 60) as u8;
        Ok(b)
    }
}

impl ToSql for TimestampTz {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        let b = self.encode_tz(p.ctx.tz_local)?;
        p.fixed(ty::TIMESTAMP_TZ, 13, &b);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.null(ty::TIMESTAMP_TZ, 13, false);
        Ok(())
    }
}

impl FromSql<'_> for TimestampTz {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.ty {
            ty::TIMESTAMP_TZ | 188 => {
                let fields = Timestamp::decode(raw).ok_or_else(|| bad::<Self>(t, "a malformed timestamp"))?;
                let (Some(&h), Some(&m)) = (raw.get(11), raw.get(12)) else {
                    return Ok(TimestampTz { local: fields, offset_minutes: 0 });
                };
                if h & 0x80 != 0 {
                    // A named region: the instant, in UTC.
                    if m & 1 != 0 {
                        return Err(bad::<Self>(t, "a region's local time; select it with SYS_EXTRACT_UTC"));
                    }
                    return Ok(TimestampTz { local: fields, offset_minutes: 0 });
                }
                let off = ((h & 0x3f) as i16 - 20) * 60 + (m as i16 - 60);
                if h & 0x40 != 0 {
                    return Ok(TimestampTz { local: fields, offset_minutes: off });
                }
                Ok(TimestampTz::from_utc(fields, off))
            }
            _ => Timestamp::from_sql(t, raw).map(|local| TimestampTz { local, offset_minutes: 0 }),
        }
    }
}

impl ToSql for std::time::SystemTime {
    /// As a `TIMESTAMP WITH TIME ZONE` in UTC.
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        let (secs, ns) = match self.duration_since(std::time::UNIX_EPOCH) {
            Ok(d) => (d.as_secs() as i64, d.subsec_nanos()),
            Err(e) => {
                let d = e.duration();
                let (s, n) = (d.as_secs() as i64, d.subsec_nanos());
                if n == 0 { (-s, 0) } else { (-s - 1, 1_000_000_000 - n) }
            }
        };
        TimestampTz { local: Timestamp::from_unix_seconds(secs, ns), offset_minutes: 0 }.to_sql(p)
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        TimestampTz::to_null(p)
    }
}

impl FromSql<'_> for std::time::SystemTime {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        let u = Timestamp::from_sql(t, raw)?;
        let secs = u.unix_seconds();
        let base = std::time::UNIX_EPOCH;
        let r = if secs >= 0 {
            base.checked_add(std::time::Duration::new(secs as u64, u.nanosecond))
        } else {
            base.checked_sub(std::time::Duration::from_secs(secs.unsigned_abs()))
                .and_then(|b| b.checked_add(std::time::Duration::from_nanos(u.nanosecond as u64)))
        };
        r.ok_or_else(|| bad::<Self>(t, "out of the range of SystemTime"))
    }
}

/// An `INTERVAL DAY TO SECOND`: the fields carry the same sign.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct IntervalDs {
    /// Days.
    pub days: i32,
    /// Hours, -23 to 23.
    pub hours: i8,
    /// Minutes, -59 to 59.
    pub minutes: i8,
    /// Seconds, -59 to 59.
    pub seconds: i8,
    /// Nanoseconds, -999,999,999 to 999,999,999.
    pub nanoseconds: i32,
}

impl IntervalDs {
    /// The interval in nanoseconds.
    pub fn as_nanos(&self) -> i128 {
        ((self.days as i128 * 24 + self.hours as i128) * 60 + self.minutes as i128) * 60_000_000_000
            + self.seconds as i128 * 1_000_000_000
            + self.nanoseconds as i128
    }
}

impl fmt::Display for IntervalDs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let neg = self.as_nanos() < 0;
        write!(
            f,
            "{}{} {:02}:{:02}:{:02}.{:09}",
            if neg { '-' } else { '+' },
            self.days.unsigned_abs(),
            self.hours.unsigned_abs(),
            self.minutes.unsigned_abs(),
            self.seconds.unsigned_abs(),
            self.nanoseconds.unsigned_abs()
        )
    }
}

impl FromSql<'_> for IntervalDs {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        if !matches!(t.ty, ty::INTERVAL_DS | 190) {
            return Err(wrong::<Self>(t));
        }
        let &[d0, d1, d2, d3, h, m, s, n0, n1, n2, n3, ..] = raw else {
            return Err(bad::<Self>(t, "a malformed interval"));
        };
        Ok(IntervalDs {
            days: (u32::from_be_bytes([d0, d1, d2, d3]) as i64 - 0x8000_0000) as i32,
            hours: (h as i16 - 60) as i8,
            minutes: (m as i16 - 60) as i8,
            seconds: (s as i16 - 60) as i8,
            nanoseconds: (u32::from_be_bytes([n0, n1, n2, n3]) as i64 - 0x8000_0000) as i32,
        })
    }
}

impl FromSql<'_> for std::time::Duration {
    /// A non-negative `INTERVAL DAY TO SECOND`.
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        let ns = IntervalDs::from_sql(t, raw)?.as_nanos();
        let ns = u128::try_from(ns).map_err(|_| bad::<Self>(t, "a negative interval"))?;
        Ok(std::time::Duration::new((ns / 1_000_000_000) as u64, (ns % 1_000_000_000) as u32))
    }
}

/// An `INTERVAL YEAR TO MONTH`: the fields carry the same sign.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct IntervalYm {
    /// Years.
    pub years: i32,
    /// Months, -11 to 11.
    pub months: i8,
}

impl fmt::Display for IntervalYm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let neg = self.years < 0 || self.months < 0;
        write!(f, "{}{:02}-{:02}", if neg { '-' } else { '+' }, self.years.unsigned_abs(), self.months.unsigned_abs())
    }
}

impl FromSql<'_> for IntervalYm {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        if !matches!(t.ty, ty::INTERVAL_YM | 189) {
            return Err(wrong::<Self>(t));
        }
        let &[y0, y1, y2, y3, m, ..] = raw else {
            return Err(bad::<Self>(t, "a malformed interval"));
        };
        Ok(IntervalYm {
            years: (u32::from_be_bytes([y0, y1, y2, y3]) as i64 - 0x8000_0000) as i32,
            months: (m as i16 - 60) as i8,
        })
    }
}

// ---- VECTOR -------------------------------------------------------------------

/// An element of a [`Vector`]: `f32` (`FLOAT32`), `f64` (`FLOAT64`) or
/// `i8` (`INT8`).
pub trait VectorElement: Copy + fmt::Debug + std::str::FromStr + sealed::Sealed {
    #[doc(hidden)]
    fn finite(self) -> bool;
    #[doc(hidden)]
    fn from_f64(f: f64) -> Option<Self>;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for f32 {}
    impl Sealed for f64 {}
    impl Sealed for i8 {}
}

impl VectorElement for f32 {
    fn finite(self) -> bool {
        self.is_finite()
    }
    fn from_f64(f: f64) -> Option<Self> {
        Some(f as f32)
    }
}
impl VectorElement for f64 {
    fn finite(self) -> bool {
        self.is_finite()
    }
    fn from_f64(f: f64) -> Option<Self> {
        Some(f)
    }
}
impl VectorElement for i8 {
    fn finite(self) -> bool {
        true
    }
    fn from_f64(f: f64) -> Option<Self> {
        (f.fract() == 0.0 && (-128.0..=127.0).contains(&f)).then_some(f as i8)
    }
}

/// A value of a `VECTOR` column (Oracle 23ai). It is sent as its text,
/// `[1.5,2,-3]`, which the server converts to the column's format;
/// `Vector(&slice)` sends a slice without copying it. Reading into a
/// `Vector<Vec<E>>` allocates; [`VectorRef`] does not.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Vector<T = Vec<f32>>(pub T);

thread_local! {
    /// The text of a vector being sent, reused.
    static VECTOR_TEXT: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

/// What a [`Vector`] can be sent from: a `Vec`, slice or array of
/// [`VectorElement`]s.
pub trait VectorElements {
    /// The element type.
    type Elem: VectorElement;
    /// The elements.
    fn elements(&self) -> &[Self::Elem];
}

impl<E: VectorElement> VectorElements for Vec<E> {
    type Elem = E;
    fn elements(&self) -> &[E] {
        self
    }
}
impl<E: VectorElement> VectorElements for &[E] {
    type Elem = E;
    fn elements(&self) -> &[E] {
        self
    }
}
impl<E: VectorElement, const N: usize> VectorElements for [E; N] {
    type Elem = E;
    fn elements(&self) -> &[E] {
        self
    }
}
impl<E: VectorElement> VectorElements for &Vec<E> {
    type Elem = E;
    fn elements(&self) -> &[E] {
        self
    }
}

impl<T: VectorElements> ToSql for Vector<T> {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        use std::fmt::Write;
        let v = self.0.elements();
        if v.is_empty() || v.len() > 65_535 {
            return Err(Error::conversion(
                ty::VECTOR,
                std::any::type_name::<Self>(),
                "a vector holds 1 to 65535 elements",
            ));
        }
        VECTOR_TEXT.with(|cell| {
            let Ok(mut s) = cell.try_borrow_mut() else {
                return Err(Error::conversion(ty::VECTOR, std::any::type_name::<Self>(), "busy"));
            };
            s.clear();
            s.push('[');
            for (i, &x) in v.iter().enumerate() {
                if !x.finite() {
                    return Err(Error::conversion(
                        ty::VECTOR,
                        std::any::type_name::<Self>(),
                        "a vector holds finite values only",
                    ));
                }
                if i > 0 {
                    s.push(',');
                }
                // Debug is the shortest text that reads back as the same value.
                let _ = write!(s, "{x:?}");
            }
            s.push(']');
            p.text(&s);
            if s.capacity() > 1 << 20 {
                *s = String::new();
            }
            Ok(())
        })
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        let max = p.ctx.max_varchar;
        p.null(ty::VARCHAR, max, true);
        Ok(())
    }
}

impl<'a, E: VectorElement> FromSql<'a> for Vector<Vec<E>> {
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        let r = VectorRef::from_sql(t, raw)?;
        let mut v = Vec::with_capacity(r.len());
        r.copy_into(&mut v);
        Ok(Vector(v))
    }
}

/// A `VECTOR` read in place from its text: its elements are parsed as they
/// are iterated, as `f32`, `f64` or `i8`.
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
    /// Whether it has none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// The elements, read as `E`; one that does not fit `E` reads as its
    /// default.
    pub fn iter<E: VectorElement + Default>(&self) -> impl Iterator<Item = E> + 'a {
        let body = self.body;
        (!body.is_empty()).then_some(body).into_iter().flat_map(|b| b.split(',')).map(|s| parse_elem(s.trim()))
    }
    /// Replaces what `out` holds with the elements, reusing its room.
    pub fn copy_into<E: VectorElement>(&self, out: &mut Vec<E>) {
        out.clear();
        if !self.body.is_empty() {
            out.extend(
                self.body.split(',').filter_map(|s| s.trim().parse::<E>().ok().or_else(|| elem_from_f64(s.trim()))),
            );
        }
    }
}

/// An element written as `1.0E+000` read as an integer type.
fn elem_from_f64<E: VectorElement>(s: &str) -> Option<E> {
    E::from_f64(s.parse().ok()?)
}

fn parse_elem<E: VectorElement + Default>(s: &str) -> E {
    s.parse().ok().or_else(|| elem_from_f64(s)).unwrap_or_default()
}

impl<'a> FromSql<'a> for VectorRef<'a> {
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        if !matches!(t.ty, ty::VECTOR) && !t.is_text() {
            return Err(wrong::<Self>(t));
        }
        let s = std::str::from_utf8(raw).map_err(|_| bad::<Self>(t, "not UTF-8"))?.trim();
        let body = s
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .ok_or_else(|| bad::<Self>(t, "a vector is [x,y,...]"))?
            .trim();
        let mut len = 0;
        if !body.is_empty() {
            for e in body.split(',') {
                let x: f64 = e.trim().parse().map_err(|_| bad::<Self>(t, "not a number"))?;
                if !x.is_finite() {
                    return Err(bad::<Self>(t, "not a finite number"));
                }
                len += 1;
            }
        }
        Ok(VectorRef { body, len })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn whole_numbers() {
        for v in [
            0i128,
            1,
            -1,
            9,
            10,
            99,
            100,
            101,
            -100,
            12345,
            -98765,
            1_000_000,
            i64::MAX as i128,
            i64::MIN as i128,
            10i128.pow(38) - 1,
            -(10i128.pow(38)) + 1,
            10i128.pow(37),
        ] {
            let n = Number::from_i128(v);
            assert_eq!(whole_number(n.as_bytes()), Ok(v), "{v}");
            assert_eq!(n.to_i128(), Some(v), "{v}");
        }
        let half: Number = "1.5".parse().unwrap();
        assert!(whole_number(half.as_bytes()).is_err());
        assert!(whole_number(&[]).is_err());
        assert!(whole_number(&[0xff, 0x65]).is_err());
        assert!(whole_number(&[0xc1, 0]).is_err());
        assert!(whole_number(&[0xc1, 1]).is_err());
        let mut big = vec![0xc1 + 19];
        big.extend([100u8; 20]);
        assert!(whole_number(&big).is_err());
    }

    #[test]
    fn numbers_match_caduceus() {
        for (input, bytes, out) in [
            ("0", "80", "0"),
            ("1", "c102", "1"),
            ("5", "c106", "5"),
            ("-5", "3e6066", "-5"),
            ("100", "c202", "100"),
            ("0.5", "c033", "0.5"),
            ("-0.5", "3f3366", "-0.5"),
            ("12.5", "c10d33", "12.5"),
            ("123.456", "c202182e3d", "123.456"),
            ("-123.456", "3d644e382966", "-123.456"),
            ("1e2", "c202", "100"),
            ("0.0001", "bf02", "0.0001"),
            ("9223372036854775807", "", "9223372036854775807"),
        ] {
            let n: Number = input.parse().unwrap();
            if !bytes.is_empty() {
                assert_eq!(hex(n.as_bytes()), bytes, "{input}");
            }
            assert_eq!(n.to_string(), out, "{input}");
            assert_eq!(Number::from_bytes(n.as_bytes()), Some(n));
        }
        assert_eq!("9223372036854775807".parse::<Number>().unwrap().to_i64(), Some(i64::MAX));
        assert_eq!("9223372036854775808".parse::<Number>().unwrap().to_i64(), None);
        assert!("9".repeat(41).parse::<Number>().is_err());
        for bad in ["", "-", "1.2.3", "abc", "1e"] {
            assert!(bad.parse::<Number>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn integers_and_floats() {
        for v in [
            0i128,
            1,
            -1,
            7,
            99,
            100,
            101,
            -100,
            12345678,
            i64::MAX as i128,
            i64::MIN as i128,
            i128::MAX,
            i128::MIN + 1,
        ] {
            let n = Number::from_i128(v);
            assert_eq!(n.to_i128(), Some(v), "{v}");
            assert_eq!(n.to_string(), v.to_string());
        }
        for f in [0.0, 1.5, -2.25, 0.1, 1e-30, 123456.789, 1e125, -9.87654321e-100, f64::MAX / 1e183] {
            let n = Number::from_f64(f).unwrap();
            assert_eq!(n.to_f64(), f, "{f}");
        }
        assert_eq!(Number::from_f64(0.1).unwrap().to_string(), "0.1");
        assert!(Number::from_f64(f64::NAN).is_none());
        assert_eq!("1.5".parse::<Number>().unwrap().to_i128(), None);
        for f in [0.0, 1.0, -1.0, 1.5, f64::MAX, f64::MIN_POSITIVE, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(binary_double(&encode_binary_double(f)), Some(f));
        }
    }

    #[test]
    fn timestamps() {
        let t = Timestamp::new(2026, 12, 4, 13, 14, 15, 123_456_789);
        let mut b = [0u8; 11];
        t.encode(&mut b);
        assert_eq!(Timestamp::decode(&b), Some(t));
        assert_eq!(Timestamp::decode(&[120, 126, 12, 4, 14, 15, 16]), Some(Timestamp::new(2026, 12, 4, 13, 14, 15, 0)));
        assert_eq!(t.to_string(), "2026-12-04 13:14:15.123456789");
        let bc = Timestamp::date(-44, 3, 15);
        bc.encode(&mut b);
        assert_eq!(Timestamp::decode(&b), Some(bc));
        assert_eq!(Timestamp::from_unix_seconds(t.unix_seconds(), t.nanosecond), t);
        assert_eq!(Timestamp::date(1970, 1, 1).unix_seconds(), 0);
        let z = TimestampTz { local: t, offset_minutes: -(3 * 60 + 30) };
        assert_eq!(TimestampTz::from_utc(z.to_utc(), z.offset_minutes), z);
        assert_eq!(z.to_string(), "2026-12-04 13:14:15.123456789 -03:30");
        assert!(Timestamp::decode(&[120, 126, 13, 4, 1, 1, 1]).is_none());
    }

    #[test]
    fn text_conversions() {
        let s = "héllo ✓ 日本 😀";
        let mut enc = Vec::new();
        encode_text(s, CS_AL16UTF16, &mut enc);
        let mut dec = Vec::new();
        assert!(decode_text(&enc, CS_AL16UTF16, &mut dec));
        assert_eq!(std::str::from_utf8(&dec).unwrap(), s);
        let mut enc = Vec::new();
        encode_text("€ café", crate::proto::CS_WE8MSWIN1252, &mut enc);
        assert_eq!(enc, [0x80, b' ', b'c', b'a', b'f', 0xe9]);
        let mut dec = Vec::new();
        assert!(decode_text(&enc, crate::proto::CS_WE8MSWIN1252, &mut dec));
        assert_eq!(std::str::from_utf8(&dec).unwrap(), "€ café");
        let mut r = Vec::new();
        rowid_text(73_000, 12, 141, 0, &mut r);
        assert_eq!(r.len(), 18);
        assert_eq!(&r[..6], b"AAAR0o");
    }
}
