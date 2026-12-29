//! Conversions between Rust values and TDS's wire formats.
//!
//! | SQL Server | Rust |
//! | :--- | :--- |
//! | `tinyint`, `smallint`, `int`, `bigint` | `u8`, `i16`, `i32`, `i64` and the other integers (checked narrowing) |
//! | `bit` | `bool` |
//! | `real`, `float` | `f32`, `f64` |
//! | `decimal`, `numeric`, `money`, `smallmoney` | [`Decimal`] (exact), `f64`, an integer when integral |
//! | `char`, `varchar`, `text`, `nchar`, `nvarchar`, `ntext`, `xml` | `&str`, `String` |
//! | `binary`, `varbinary`, `image`, `rowversion` | `&[u8]`, `Vec<u8>` |
//! | `uniqueidentifier` | [`Guid`] |
//! | `date` | [`Date`] |
//! | `time` | [`Time`], `Duration` |
//! | `datetime`, `smalldatetime`, `datetime2` | [`DateTime`], `SystemTime` (as UTC) |
//! | `datetimeoffset` | [`DateTimeOffset`], `SystemTime`, [`DateTime`] (its wall time) |
//! | `sql_variant` | whatever its value is |
//! | NULL | `Option<T>` |
//!
//! Every string of the protocol is UTF-16; `nvarchar` values are converted
//! to UTF-8 as the row is read, into a buffer the connection reuses, so
//! `&str` borrows it and nothing is allocated. `varchar` is read in the
//! column's collation: ASCII, UTF-8 (the `_UTF8` collations), Windows-1252
//! (Latin1 collations) and the other single-byte code pages (874, 1250,
//! 1251, 1253 to 1258, 437, 850); a double-byte one (932, 936, 949, 950)
//! fails the conversion: cast such a column to `nvarchar`.

use crate::error::{Error, Result};
use crate::proto::{put_uint, put_utf16, types as ty, utf16_len};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How a column's values are read, whatever the type code that says so: an
/// `int` and an `int` that may be NULL are both [`Kind::Int`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Kind {
    /// No value, as a `NULL` literal's column.
    #[default]
    Null,
    /// `tinyint`, `smallint`, `int`, `bigint`.
    Int,
    /// `bit`.
    Bit,
    /// `real`, `float`.
    Float,
    /// `money`, `smallmoney`.
    Money,
    /// `decimal`, `numeric`.
    Decimal,
    /// `datetime`, `smalldatetime`.
    DateTime,
    /// `date`.
    Date,
    /// `time`.
    Time,
    /// `datetime2`.
    DateTime2,
    /// `datetimeoffset`.
    DateTimeOffset,
    /// `char`, `varchar`, `text`: bytes in the collation's code page.
    Char,
    /// `nchar`, `nvarchar`, `ntext`, `xml`: UTF-16.
    NChar,
    /// `binary`, `varbinary`, `image`, CLR types.
    Binary,
    /// `uniqueidentifier`.
    Guid,
    /// `sql_variant`.
    Variant,
}

/// A column's collation, as TDS sends it: the LCID and flags, and the sort
/// order of a `SQL_` collation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Collation(pub(crate) [u8; 5]);

impl Collation {
    /// A collation from the five bytes TDS sends: the LCID in the low 20
    /// bits of the first four (little-endian), the flags in the next 8
    /// (0x01 ignore case, 0x02 ignore accent, 0x04 ignore kana, 0x08 ignore
    /// width, 0x10 binary, 0x20 binary2, 0x40 UTF-8), the version in the top
    /// 4, then the sort order of a `SQL_` collation.
    pub const fn from_bytes(b: [u8; 5]) -> Self {
        Collation(b)
    }

    /// The five bytes TDS sends.
    pub const fn to_bytes(self) -> [u8; 5] {
        self.0
    }

    fn lcid(&self) -> u32 {
        u32::from_le_bytes([self.0[0], self.0[1], self.0[2], self.0[3]]) & 0xf_ffff
    }
    fn flags(&self) -> u8 {
        (u32::from_le_bytes([self.0[0], self.0[1], self.0[2], self.0[3]]) >> 20) as u8
    }
    fn sort_id(&self) -> u8 {
        self.0[4]
    }

    /// The collation's code page: 65001 for a `_UTF8` one, 0 for one the
    /// driver does not know.
    pub fn code_page(&self) -> u16 {
        if self.flags() & 0x40 != 0 {
            return 65001;
        }
        if self.sort_id() != 0 {
            return sort_code_page(self.sort_id());
        }
        let lcid = self.lcid();
        match lcid & 0x3ff {
            0x03 | 0x06 | 0x07 | 0x09 | 0x0a | 0x0b | 0x0c | 0x0f | 0x10 | 0x13 | 0x14 | 0x16 | 0x1d | 0x21 | 0x2d
            | 0x36 | 0x38 | 0x3c | 0x3e | 0x41 | 0x52 | 0x56 | 0x62 | 0x6e => 1252,
            0x05 | 0x0e | 0x15 | 0x18 | 0x1b | 0x1c | 0x24 => 1250,
            // Serbian, Croatian and Bosnian share 0x1a: Cyrillic or Latin by
            // sublanguage.
            0x1a => match lcid & 0xffff {
                0x0c1a | 0x1c1a | 0x201a | 0x301a => 1251,
                _ => 1250,
            },
            0x02 | 0x19 | 0x22 | 0x23 | 0x2f | 0x3f | 0x40 | 0x44 | 0x50 | 0x6d | 0x85 => 1251,
            0x08 => 1253,
            0x1f | 0x2c | 0x43 => 1254,
            0x0d => 1255,
            0x01 | 0x20 | 0x29 | 0x8c => 1256,
            0x25..=0x27 => 1257,
            0x2a => 1258,
            0x1e => 874,
            _ => 0,
        }
    }
}

/// The code pages of the `SQL_` collations' sort orders, as SQL Server 2022
/// reports them.
fn sort_code_page(id: u8) -> u16 {
    match id {
        30..=34 => 437,
        40..=44 | 49 | 55..=61 => 850,
        51..=54 | 183..=186 | 210..=219 => 1252,
        81..=96 => 1250,
        105..=108 => 1251,
        113 | 114 | 120 | 122 | 124 => 1253,
        129 | 130 => 1254,
        137 | 138 => 1255,
        145 | 146 => 1256,
        153..=160 => 1257,
        _ => 0,
    }
}

/// Windows-1252's characters for 0x80 to 0x9f; the rest is Latin-1.
const CP1252_HIGH: [u16; 32] = [
    0x20ac, 0x81, 0x201a, 0x0192, 0x201e, 0x2026, 0x2020, 0x2021, 0x02c6, 0x2030, 0x0160, 0x2039, 0x0152, 0x8d, 0x017d,
    0x8f, 0x90, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014, 0x02dc, 0x2122, 0x0161, 0x203a, 0x0153, 0x9d,
    0x017e, 0x0178,
];

/// Converts `varchar` bytes to UTF-8 into `out`. `Ok(false)` means the
/// bytes are already UTF-8 and were not copied; `Err` a code page the
/// driver does not read.
pub(crate) fn char_to_utf8(b: &[u8], coll: Collation, out: &mut Vec<u8>) -> std::result::Result<bool, ()> {
    if b.is_ascii() {
        return Ok(false);
    }
    match coll.code_page() {
        65001 => std::str::from_utf8(b).map(|_| false).map_err(|_| ()),
        1252 => {
            let mut tmp = [0u8; 4];
            for &c in b {
                let ch = if (0x80..0xa0).contains(&c) {
                    CP1252_HIGH.get((c - 0x80) as usize).copied().unwrap_or(0xfffd)
                } else {
                    c as u16
                };
                let ch = char::from_u32(ch as u32).unwrap_or(char::REPLACEMENT_CHARACTER);
                out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
            }
            Ok(true)
        }
        cp => {
            let table = crate::codepage::high_table(cp).ok_or(())?;
            let mut tmp = [0u8; 4];
            for &c in b {
                let ch = match c.checked_sub(0x80) {
                    Some(i) => table.get(usize::from(i)).copied().unwrap_or(0xfffd),
                    None => u16::from(c),
                };
                let ch = char::from_u32(u32::from(ch)).unwrap_or(char::REPLACEMENT_CHARACTER);
                out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
            }
            Ok(true)
        }
    }
}

/// Converts UTF-16 (little-endian, as a parameter carries it) to `varchar`
/// bytes in the collation's code page, into `out`; a character the code
/// page has not is `?`, as SQL Server converts it. `Err` is a code page the
/// driver does not write.
pub(crate) fn utf16_to_char(src: &[u8], coll: Collation, out: &mut Vec<u8>) -> std::result::Result<(), ()> {
    let cp = coll.code_page();
    let table = match cp {
        65001 | 1252 => None,
        cp => Some(crate::codepage::high_table(cp).ok_or(())?),
    };
    let units = src.chunks_exact(2).filter_map(|u| u.first_chunk::<2>().map(|&b| u16::from_le_bytes(b)));
    let mut tmp = [0u8; 4];
    for ch in char::decode_utf16(units) {
        let ch = ch.unwrap_or(char::REPLACEMENT_CHARACTER);
        if ch.is_ascii() {
            out.push(ch as u8);
            continue;
        }
        if cp == 65001 {
            out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
            continue;
        }
        let c = u32::from(ch);
        let high = match table {
            None if (0xa0..=0xff).contains(&c) => Some(c as u8),
            None => CP1252_HIGH.iter().position(|&h| u32::from(h) == c).map(|i| 0x80 + i as u8),
            Some(t) => t.iter().position(|&h| u32::from(h) == c).map(|i| 0x80 + i as u8),
        };
        out.push(high.unwrap_or(b'?'));
    }
    Ok(())
}

/// A column's or a value's type, as TYPE_INFO describes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TypeInfo {
    pub(crate) ty: u8,
    pub(crate) kind: Kind,
    pub(crate) size: u32,
    pub(crate) precision: u8,
    pub(crate) scale: u8,
    pub(crate) collation: Collation,
    /// The `(max)` types, `xml` and CLR types, whose values come in chunks.
    pub(crate) plp: bool,
    /// `text`, `ntext` and `image`, whose values carry a text pointer first.
    pub(crate) text: bool,
    /// Which CLR type a `UDT` is: geometry, geography, hierarchyid or other.
    pub(crate) udt: u8,
}

impl TypeInfo {
    /// The TDS type code, from [`types`](crate::types).
    pub fn type_code(&self) -> u8 {
        self.ty
    }
    /// How the values are read.
    pub fn kind(&self) -> Kind {
        self.kind
    }
    /// The length in bytes, the most for a variable type; for an integer,
    /// float or money that may be NULL, the width of the values.
    pub fn size(&self) -> u32 {
        self.size
    }
    /// A decimal's precision.
    pub fn precision(&self) -> u8 {
        self.precision
    }
    /// A decimal's scale, or the fractional digits of `time`, `datetime2`
    /// and `datetimeoffset`.
    pub fn scale(&self) -> u8 {
        self.scale
    }
    /// The collation of a `char` or `varchar`.
    pub fn collation(&self) -> Collation {
        self.collation
    }
    /// Whether the type is one of the `(max)` ones, `xml` or a CLR type.
    pub fn is_max(&self) -> bool {
        self.plp || self.text
    }

    /// The type as SQL Server names it: `INT`, `NVARCHAR`, `DATETIME2` and so on.
    pub fn type_name(&self) -> &'static str {
        match self.ty {
            ty::INT1 => "TINYINT",
            ty::INT2 => "SMALLINT",
            ty::INT4 => "INT",
            ty::INT8 => "BIGINT",
            ty::INTN => match self.size {
                1 => "TINYINT",
                2 => "SMALLINT",
                4 => "INT",
                _ => "BIGINT",
            },
            ty::BIT | ty::BITN => "BIT",
            ty::FLT4 => "REAL",
            ty::FLT8 => "FLOAT",
            ty::FLTN => {
                if self.size == 4 {
                    "REAL"
                } else {
                    "FLOAT"
                }
            }
            ty::MONEY4 => "SMALLMONEY",
            ty::MONEY => "MONEY",
            ty::MONEYN => {
                if self.size == 4 {
                    "SMALLMONEY"
                } else {
                    "MONEY"
                }
            }
            ty::DATETIM4 => "SMALLDATETIME",
            ty::DATETIME => "DATETIME",
            ty::DATETIMEN => {
                if self.size == 4 {
                    "SMALLDATETIME"
                } else {
                    "DATETIME"
                }
            }
            ty::DECIMAL | ty::DECIMALN => "DECIMAL",
            ty::NUMERIC | ty::NUMERICN => "NUMERIC",
            ty::DATEN => "DATE",
            ty::TIMEN => "TIME",
            ty::DATETIME2N => "DATETIME2",
            ty::DATETIMEOFFSETN => "DATETIMEOFFSET",
            ty::BIGVARCHAR | ty::VARCHAR => "VARCHAR",
            ty::BIGCHAR | ty::CHAR => "CHAR",
            ty::NVARCHAR => "NVARCHAR",
            ty::NCHAR => "NCHAR",
            ty::TEXT => "TEXT",
            ty::NTEXT => "NTEXT",
            ty::BIGVARBINARY | ty::VARBINARY => "VARBINARY",
            ty::BIGBINARY | ty::BINARY => "BINARY",
            ty::IMAGE => "IMAGE",
            ty::GUID => "UNIQUEIDENTIFIER",
            ty::XML => "XML",
            ty::UDT => "UDT",
            ty::VARIANT => "SQL_VARIANT",
            _ => "",
        }
    }

    pub(crate) fn set_kind(&mut self) {
        self.kind = match self.ty {
            ty::INT1 | ty::INT2 | ty::INT4 | ty::INT8 | ty::INTN => Kind::Int,
            ty::BIT | ty::BITN => Kind::Bit,
            ty::FLT4 | ty::FLT8 | ty::FLTN => Kind::Float,
            ty::MONEY | ty::MONEY4 | ty::MONEYN => Kind::Money,
            ty::DECIMAL | ty::NUMERIC | ty::DECIMALN | ty::NUMERICN => Kind::Decimal,
            ty::DATETIME | ty::DATETIM4 | ty::DATETIMEN => Kind::DateTime,
            ty::DATEN => Kind::Date,
            ty::TIMEN => Kind::Time,
            ty::DATETIME2N => Kind::DateTime2,
            ty::DATETIMEOFFSETN => Kind::DateTimeOffset,
            ty::BIGVARCHAR | ty::BIGCHAR | ty::VARCHAR | ty::CHAR | ty::TEXT => Kind::Char,
            ty::NVARCHAR | ty::NCHAR | ty::NTEXT | ty::XML => Kind::NChar,
            ty::BIGVARBINARY | ty::BIGBINARY | ty::VARBINARY | ty::BINARY | ty::IMAGE | ty::UDT => Kind::Binary,
            ty::GUID => Kind::Guid,
            ty::VARIANT => Kind::Variant,
            _ => Kind::Null,
        };
    }

    /// The base type and value of a `sql_variant`: its type code, the
    /// type's properties, then the value.
    pub(crate) fn variant(v: &[u8]) -> Option<(TypeInfo, &[u8])> {
        let (&code, rest) = v.split_first()?;
        let (&n, rest) = rest.split_first()?;
        let (props, data) = rest.split_at_checked(n as usize)?;
        let mut t = TypeInfo { ty: code, size: data.len() as u32, ..Default::default() };
        match (code, props) {
            (ty::DECIMALN | ty::NUMERICN, &[p, s]) => (t.precision, t.scale) = (p, s),
            (ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN, &[s]) => t.scale = s,
            (ty::BIGVARCHAR | ty::BIGCHAR, &[_, _, c0, c1, c2, c3, c4]) => {
                t.collation = Collation([c0, c1, c2, c3, c4])
            }
            _ => {}
        }
        t.set_kind();
        matches!(t.kind, Kind::Null | Kind::Variant).then_some(()).map_or(Some((t, data)), |_| None)
    }
}

// ---- the traits -------------------------------------------------------------

/// Where a parameter is written: its declaration (`bigint`,
/// `nvarchar(4000)`, ...) and its TYPE_INFO and value, both in buffers the
/// connection reuses.
pub struct Param<'a> {
    pub(crate) decl: &'a mut Vec<u8>,
    pub(crate) out: &'a mut Vec<u8>,
}

impl Param<'_> {
    #[inline(always)]
    fn put(&mut self, decl: &[u8], head: &[u8]) {
        self.decl.extend_from_slice(decl);
        self.out.extend_from_slice(head);
    }
}

/// A value that can be sent as a parameter.
///
/// `to_sql` writes the parameter's declaration and its value straight into
/// the connection's buffers. Sending a value never allocates once the
/// buffers have grown to fit.
pub trait ToSql {
    /// Writes the value.
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()>;
    /// Writes NULL of this type, for `None`.
    fn to_null(p: &mut Param<'_>) -> Result<()>
    where
        Self: Sized,
    {
        null_nvarchar(p)
    }
}

/// A value that can be read from a column.
///
/// `'a` is the lifetime of the row, so `&str` and `&[u8]` borrow the bytes
/// received and copy nothing.
pub trait FromSql<'a>: Sized {
    /// Decodes a non-NULL value of type `t`. The value of a `char`,
    /// `nchar` and the other text types is UTF-8 here, already converted.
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

fn null_nvarchar(p: &mut Param<'_>) -> Result<()> {
    p.put(b"nvarchar(4000)", &[ty::NVARCHAR, 0x40, 0x1f, 0, 0, 0, 0, 0, 0xff, 0xff]);
    Ok(())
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

// ---- integers -----------------------------------------------------------------

/// A signed integer value: from an integer, a bit, an integral decimal,
/// money or float, or text.
fn int_of<T>(t: &TypeInfo, raw: &[u8]) -> Result<i128> {
    match t.kind {
        Kind::Int => match *raw {
            [b] => Ok(b as i128),
            [a, b] => Ok(i16::from_le_bytes([a, b]) as i128),
            [a, b, c, d] => Ok(i32::from_le_bytes([a, b, c, d]) as i128),
            [a, b, c, d, e, f, g, h] => Ok(i64::from_le_bytes([a, b, c, d, e, f, g, h]) as i128),
            _ => Err(bad::<T>(t, "malformed integer")),
        },
        Kind::Bit => raw.first().map(|b| (b & 1) as i128).ok_or_else(|| bad::<T>(t, "malformed bit")),
        Kind::Decimal | Kind::Money => {
            let d = Decimal::decode(t, raw).ok_or_else(|| bad::<T>(t, "malformed decimal"))?;
            d.to_integral().ok_or_else(|| bad::<T>(t, "not an integer"))
        }
        Kind::Float => {
            let f = f64::from_sql(t, raw)?;
            if f.fract() != 0.0 || !(-1.7e38..1.7e38).contains(&f) {
                return Err(bad::<T>(t, "not an integer"));
            }
            Ok(f as i128)
        }
        Kind::Char | Kind::NChar => std::str::from_utf8(raw)
            .ok()
            .and_then(|s| s.trim().parse::<i128>().ok())
            .ok_or_else(|| bad::<T>(t, "not an integer")),
        _ => Err(wrong::<T>(t)),
    }
}

macro_rules! int_type {
    ($t:ty, $decl:expr, $wire:ty, $width:expr, $fast:expr) => {
        impl ToSql for $t {
            #[inline]
            fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
                p.put($decl, &[ty::INTN, $width, $width]);
                p.out.extend_from_slice(&(<$wire>::from(*self)).to_le_bytes());
                Ok(())
            }
            fn to_null(p: &mut Param<'_>) -> Result<()> {
                p.put($decl, &[ty::INTN, $width, 0]);
                Ok(())
            }
        }

        impl FromSql<'_> for $t {
            #[inline]
            fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
                // The common case first: a column of this very type.
                if $fast && t.kind == Kind::Int {
                    if let Ok(a) = <[u8; std::mem::size_of::<$t>()]>::try_from(raw) {
                        return Ok(<$t>::from_le_bytes(a));
                    }
                }
                let v = int_of::<$t>(t, raw)?;
                <$t>::try_from(v).map_err(|_| bad::<$t>(t, "out of range"))
            }
        }
    };
}

// tinyint is unsigned in SQL Server, the other integers signed.
int_type!(u8, b"tinyint", u8, 1, true);
int_type!(i16, b"smallint", i16, 2, true);
int_type!(i32, b"int", i32, 4, true);
int_type!(i64, b"bigint", i64, 8, true);
int_type!(i8, b"smallint", i16, 2, false);
int_type!(u16, b"int", i32, 4, false);
int_type!(u32, b"bigint", i64, 8, false);

impl ToSql for u64 {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        match i64::try_from(*self) {
            Ok(v) => v.to_sql(p),
            Err(_) => Decimal { negative: false, mantissa: *self as u128, scale: 0 }.to_sql(p),
        }
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        i64::to_null(p)
    }
}

impl FromSql<'_> for u64 {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        let v = int_of::<u64>(t, raw)?;
        u64::try_from(v).map_err(|_| bad::<u64>(t, "out of range"))
    }
}

impl ToSql for bool {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.put(b"bit", &[ty::BITN, 1, 1, *self as u8]);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"bit", &[ty::BITN, 1, 0]);
        Ok(())
    }
}

impl FromSql<'_> for bool {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match (t.kind, raw) {
            (Kind::Bit, [b]) => Ok(b & 1 != 0),
            (Kind::Char | Kind::NChar, s) => match s {
                b"1" | b"true" | b"TRUE" | b"True" => Ok(true),
                b"0" | b"false" | b"FALSE" | b"False" => Ok(false),
                _ => Err(bad::<bool>(t, "not a boolean")),
            },
            _ => int_of::<bool>(t, raw).map(|v| v != 0),
        }
    }
}

// ---- floats -------------------------------------------------------------------

impl ToSql for f64 {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if !self.is_finite() {
            return Err(Error::conversion(ty::FLTN, "f64", "SQL Server has no NaN or infinity"));
        }
        p.put(b"float", &[ty::FLTN, 8, 8]);
        p.out.extend_from_slice(&self.to_le_bytes());
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"float", &[ty::FLTN, 8, 0]);
        Ok(())
    }
}

impl ToSql for f32 {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if !self.is_finite() {
            return Err(Error::conversion(ty::FLTN, "f32", "SQL Server has no NaN or infinity"));
        }
        p.put(b"real", &[ty::FLTN, 4, 4]);
        p.out.extend_from_slice(&self.to_le_bytes());
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"real", &[ty::FLTN, 4, 0]);
        Ok(())
    }
}

impl FromSql<'_> for f64 {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match (t.kind, raw) {
            (Kind::Float, &[a, b, c, d, e, f, g, h]) => Ok(f64::from_le_bytes([a, b, c, d, e, f, g, h])),
            (Kind::Float, &[a, b, c, d]) => Ok(f32::from_le_bytes([a, b, c, d]) as f64),
            (Kind::Decimal | Kind::Money, _) => {
                Decimal::decode(t, raw).map(|d| d.to_f64()).ok_or_else(|| bad::<f64>(t, "malformed decimal"))
            }
            (Kind::Char | Kind::NChar, s) => std::str::from_utf8(s)
                .ok()
                .and_then(|s| s.trim().parse().ok())
                .ok_or_else(|| bad::<f64>(t, "not a number")),
            (Kind::Int | Kind::Bit, _) => int_of::<f64>(t, raw).map(|v| v as f64),
            _ => Err(wrong::<f64>(t)),
        }
    }
}

impl FromSql<'_> for f32 {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match (t.kind, raw) {
            (Kind::Float, &[a, b, c, d]) => Ok(f32::from_le_bytes([a, b, c, d])),
            _ => f64::from_sql(t, raw).map(|v| v as f32),
        }
    }
}

// ---- text and bytes -------------------------------------------------------------

#[inline]
fn put_nvarchar(p: &mut Param<'_>, s: &str) -> Result<()> {
    let n = 2 * utf16_len(s);
    if n <= 8000 {
        p.put(b"nvarchar(4000)", &[ty::NVARCHAR, 0x40, 0x1f, 0, 0, 0, 0, 0]);
        p.out.extend_from_slice(&(n as u16).to_le_bytes());
        put_utf16(p.out, s);
    } else {
        p.put(b"nvarchar(max)", &[ty::NVARCHAR, 0xff, 0xff, 0, 0, 0, 0, 0]);
        put_plp(p.out, n, |out| put_utf16(out, s))?;
    }
    Ok(())
}

/// Writes a PLP value of `n` bytes, in one chunk.
fn put_plp(out: &mut Vec<u8>, n: usize, body: impl FnOnce(&mut Vec<u8>)) -> Result<()> {
    let chunk = u32::try_from(n).map_err(|_| Error::conversion(ty::NVARCHAR, "value", "longer than 4 GiB"))?;
    out.extend_from_slice(&(n as u64).to_le_bytes());
    out.extend_from_slice(&chunk.to_le_bytes());
    body(out);
    out.extend_from_slice(&0u32.to_le_bytes());
    Ok(())
}

impl ToSql for str {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        put_nvarchar(p, self)
    }
}

impl ToSql for String {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        put_nvarchar(p, self)
    }
}

impl<'a> FromSql<'a> for &'a str {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        match t.kind {
            Kind::Char | Kind::NChar => std::str::from_utf8(raw).map_err(|_| bad::<&str>(t, "invalid UTF-8")),
            _ => Err(wrong::<&str>(t)),
        }
    }
}

impl FromSql<'_> for String {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.kind {
            Kind::Guid => Guid::from_sql(t, raw).map(|g| g.to_string()),
            Kind::Decimal | Kind::Money => Decimal::from_sql(t, raw).map(|d| d.to_string()),
            _ => <&str>::from_sql(t, raw).map(str::to_owned),
        }
    }
}

#[inline]
fn put_varbinary(p: &mut Param<'_>, b: &[u8]) -> Result<()> {
    if b.len() <= 8000 {
        p.put(b"varbinary(8000)", &[ty::BIGVARBINARY, 0x40, 0x1f]);
        p.out.extend_from_slice(&(b.len() as u16).to_le_bytes());
        p.out.extend_from_slice(b);
    } else {
        p.put(b"varbinary(max)", &[ty::BIGVARBINARY, 0xff, 0xff]);
        put_plp(p.out, b.len(), |out| out.extend_from_slice(b))?;
    }
    Ok(())
}

fn null_varbinary(p: &mut Param<'_>) -> Result<()> {
    p.put(b"varbinary(8000)", &[ty::BIGVARBINARY, 0x40, 0x1f, 0xff, 0xff]);
    Ok(())
}

impl ToSql for [u8] {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        put_varbinary(p, self)
    }
}

impl ToSql for Vec<u8> {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        put_varbinary(p, self)
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        null_varbinary(p)
    }
}

impl<const N: usize> ToSql for [u8; N] {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        put_varbinary(p, self)
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        null_varbinary(p)
    }
}

impl<'a> FromSql<'a> for &'a [u8] {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &'a [u8]) -> Result<Self> {
        match t.kind {
            Kind::Binary | Kind::Char | Kind::NChar | Kind::Guid => Ok(raw),
            _ => Err(wrong::<&[u8]>(t)),
        }
    }
}

impl FromSql<'_> for Vec<u8> {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        <&[u8]>::from_sql(t, raw).map(<[u8]>::to_vec)
    }
}

// ---- decimal ------------------------------------------------------------------

/// A `decimal`, `numeric` or `money` value, exact: `mantissa / 10^scale`,
/// negative if `negative`. SQL Server's decimals hold up to 38 digits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Decimal {
    /// Whether the value is below zero.
    pub negative: bool,
    /// The digits, as an integer: below 10^38.
    pub mantissa: u128,
    /// How many of the digits are after the point: 0 to 38.
    pub scale: u8,
}

const MAX_MANTISSA: u128 = 10u128.pow(38) - 1;

impl Decimal {
    /// `value / 10^scale`.
    pub fn new(value: i128, scale: u8) -> Self {
        Self { negative: value < 0, mantissa: value.unsigned_abs(), scale }
    }

    /// The value as the nearest `f64`.
    pub fn to_f64(&self) -> f64 {
        let v = if self.mantissa < 1 << 53 && self.scale <= 22 {
            self.mantissa as f64 / 10f64.powi(self.scale as i32)
        } else {
            self.to_string().parse().unwrap_or(f64::NAN)
        };
        if self.negative { -v } else { v }
    }

    /// The value, if it is an integer.
    fn to_integral(self) -> Option<i128> {
        let p = 10u128.checked_pow(self.scale as u32)?;
        if !self.mantissa.is_multiple_of(p) {
            return None;
        }
        let v = i128::try_from(self.mantissa / p).ok()?;
        Some(if self.negative { -v } else { v })
    }

    pub(crate) fn decode(t: &TypeInfo, raw: &[u8]) -> Option<Self> {
        match t.kind {
            Kind::Decimal => {
                let (&sign, m) = raw.split_first()?;
                if m.is_empty() || m.len() > 16 {
                    return None;
                }
                let mut b = [0u8; 16];
                b.get_mut(..m.len())?.copy_from_slice(m);
                let mantissa = u128::from_le_bytes(b);
                Some(Decimal { negative: sign == 0 && mantissa != 0, mantissa, scale: t.scale })
            }
            Kind::Money => {
                let v = match *raw {
                    [a, b, c, d] => i32::from_le_bytes([a, b, c, d]) as i64,
                    // The high four bytes first.
                    [a, b, c, d, e, f, g, h] => {
                        ((i32::from_le_bytes([a, b, c, d]) as i64) << 32) | u32::from_le_bytes([e, f, g, h]) as i64
                    }
                    _ => return None,
                };
                Some(Decimal::new(v as i128, 4))
            }
            _ => None,
        }
    }
}

impl std::fmt::Display for Decimal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut digits = [0u8; 40];
        let mut i = digits.len();
        let mut m = self.mantissa;
        loop {
            i -= 1;
            if let Some(d) = digits.get_mut(i) {
                *d = b'0' + (m % 10) as u8;
            }
            m /= 10;
            if m == 0 || i == 0 {
                break;
            }
        }
        let d = std::str::from_utf8(digits.get(i..).unwrap_or_default()).unwrap_or("0");
        if self.negative && self.mantissa != 0 {
            f.write_str("-")?;
        }
        let scale = self.scale as usize;
        if scale == 0 {
            return f.write_str(d);
        }
        if d.len() <= scale {
            f.write_str("0.")?;
            for _ in 0..scale - d.len() {
                f.write_str("0")?;
            }
            return f.write_str(d);
        }
        let (int, frac) = d.split_at(d.len() - scale);
        write!(f, "{int}.{frac}")
    }
}

impl std::str::FromStr for Decimal {
    type Err = Error;
    /// Parses `-123.4500`: an optional sign, digits, an optional point and
    /// more digits, 38 at most.
    fn from_str(s: &str) -> Result<Self> {
        let bad = || Error::conversion(ty::DECIMALN, "Decimal", "not a decimal number");
        let (negative, s) = match s.as_bytes().first() {
            Some(b'-') => (true, s.get(1..).unwrap_or_default()),
            Some(b'+') => (false, s.get(1..).unwrap_or_default()),
            _ => (false, s),
        };
        let (int, frac) = s.split_once('.').unwrap_or((s, ""));
        if int.is_empty() && frac.is_empty() {
            return Err(bad());
        }
        let mut mantissa: u128 = 0;
        for c in int.bytes().chain(frac.bytes()) {
            if !c.is_ascii_digit() {
                return Err(bad());
            }
            mantissa = mantissa.checked_mul(10).and_then(|m| m.checked_add((c - b'0') as u128)).ok_or_else(bad)?;
        }
        if mantissa > MAX_MANTISSA || frac.len() > 38 {
            return Err(Error::conversion(ty::DECIMALN, "Decimal", "more than 38 digits"));
        }
        Ok(Decimal { negative, mantissa, scale: frac.len() as u8 })
    }
}

impl ToSql for Decimal {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if self.mantissa > MAX_MANTISSA || self.scale > 38 {
            return Err(Error::conversion(ty::DECIMALN, "Decimal", "more than 38 digits"));
        }
        p.decl.extend_from_slice(b"decimal(38,");
        put_uint(p.decl, self.scale as u64);
        p.decl.push(b')');
        p.out.extend_from_slice(&[ty::DECIMALN, 17, 38, self.scale, 17, !self.negative as u8]);
        p.out.extend_from_slice(&self.mantissa.to_le_bytes());
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"decimal(38,0)", &[ty::DECIMALN, 17, 38, 0, 0]);
        Ok(())
    }
}

impl FromSql<'_> for Decimal {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.kind {
            Kind::Decimal | Kind::Money => {
                Decimal::decode(t, raw).ok_or_else(|| bad::<Decimal>(t, "malformed decimal"))
            }
            Kind::Int | Kind::Bit => int_of::<Decimal>(t, raw).map(|v| Decimal::new(v, 0)),
            Kind::Char | Kind::NChar => std::str::from_utf8(raw)
                .ok()
                .and_then(|s| s.trim().parse().ok())
                .ok_or_else(|| bad::<Decimal>(t, "not a decimal")),
            _ => Err(wrong::<Decimal>(t)),
        }
    }
}

// ---- uniqueidentifier -------------------------------------------------------------

/// A `uniqueidentifier`, in the order it is written as text:
/// `6F9619FF-8B86-D011-B42D-00C04FC964FF` is `[0x6F, 0x96, ...]`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Guid(pub [u8; 16]);

/// The first three groups are little-endian on the wire.
const GUID_ORDER: [usize; 16] = [3, 2, 1, 0, 5, 4, 7, 6, 8, 9, 10, 11, 12, 13, 14, 15];

impl Guid {
    fn swap(b: &[u8; 16]) -> [u8; 16] {
        let mut out = [0u8; 16];
        for (o, &i) in out.iter_mut().zip(GUID_ORDER.iter()) {
            *o = b.get(i).copied().unwrap_or(0);
        }
        out
    }
}

impl std::fmt::Display for Guid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, b) in self.0.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                f.write_str("-")?;
            }
            write!(f, "{b:02X}")?;
        }
        Ok(())
    }
}

impl std::str::FromStr for Guid {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let bad = || Error::conversion(ty::GUID, "Guid", "not a GUID");
        let s = s.trim_start_matches('{').trim_end_matches('}');
        let mut out = [0u8; 16];
        let mut hex = s.bytes().filter(|&c| c != b'-');
        for o in &mut out {
            let hi = (hex.next().ok_or_else(bad)? as char).to_digit(16).ok_or_else(bad)?;
            let lo = (hex.next().ok_or_else(bad)? as char).to_digit(16).ok_or_else(bad)?;
            *o = (hi * 16 + lo) as u8;
        }
        if hex.next().is_some() || s.len() != 36 {
            return Err(bad());
        }
        Ok(Guid(out))
    }
}

impl ToSql for Guid {
    #[inline]
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.put(b"uniqueidentifier", &[ty::GUID, 16, 16]);
        p.out.extend_from_slice(&Guid::swap(&self.0));
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"uniqueidentifier", &[ty::GUID, 16, 0]);
        Ok(())
    }
}

impl FromSql<'_> for Guid {
    #[inline]
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match (t.kind, <&[u8; 16]>::try_from(raw)) {
            (Kind::Guid, Ok(b)) => Ok(Guid(Guid::swap(b))),
            (Kind::Char | Kind::NChar, _) => {
                std::str::from_utf8(raw).map_err(|_| bad::<Guid>(t, "not a GUID")).and_then(str::parse)
            }
            (Kind::Guid, _) => Err(bad::<Guid>(t, "malformed uniqueidentifier")),
            _ => Err(wrong::<Guid>(t)),
        }
    }
}

// ---- dates and times ----------------------------------------------------------------

/// A `date`, 0001-01-01 to 9999-12-31.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    /// 1–9999.
    pub year: u16,
    /// 1–12.
    pub month: u8,
    /// 1–31.
    pub day: u8,
}

impl Default for Date {
    fn default() -> Self {
        Date { year: 1, month: 1, day: 1 }
    }
}

/// A `time`: a time of day, to 100 nanoseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time {
    /// 0–23.
    pub hour: u8,
    /// 0–59.
    pub minute: u8,
    /// 0–59.
    pub second: u8,
    /// 0–999 999 999; SQL Server keeps hundreds of nanoseconds.
    pub nanos: u32,
}

/// A `datetime2`, `datetime` or `smalldatetime`: a date and a time of day,
/// with no time zone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime {
    /// The date.
    pub date: Date,
    /// The time of day.
    pub time: Time,
}

/// A `datetimeoffset`: a wall time and its offset from UTC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct DateTimeOffset {
    /// The wall time at the offset.
    pub local: DateTime,
    /// Minutes east of UTC, −840 to 840.
    pub offset_minutes: i16,
}

/// Days from 0001-01-01 to 1970-01-01, and to 1900-01-01, where `datetime`
/// counts from.
const UNIX_DAYS: i64 = 719_162;
const DAYS_1900: i64 = 693_595;
const DAY_NANOS: i64 = 86_400_000_000_000;

/// Days since 1970-01-01 of a proleptic Gregorian date (Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The date `days` after 1970-01-01.
fn civil_from_days(z: i64) -> (i64, u8, u8) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u8;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u8;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

impl Date {
    /// Days since 0001-01-01.
    fn days(&self) -> i64 {
        days_from_civil(self.year as i64, self.month as i64, self.day as i64) + UNIX_DAYS
    }

    fn from_days(days: i64) -> Option<Self> {
        let (y, m, d) = civil_from_days(days - UNIX_DAYS);
        (1..=9999).contains(&y).then_some(Date { year: y as u16, month: m, day: d })
    }

    fn valid(&self) -> bool {
        let leap = self.year.is_multiple_of(4) && (!self.year.is_multiple_of(100) || self.year.is_multiple_of(400));
        let max = match self.month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if leap => 29,
            2 => 28,
            _ => return false,
        };
        (1..=9999).contains(&self.year) && (1..=max).contains(&self.day)
    }
}

impl Time {
    fn nanos_of_day(&self) -> i64 {
        (self.hour as i64 * 3600 + self.minute as i64 * 60 + self.second as i64) * 1_000_000_000 + self.nanos as i64
    }

    fn from_nanos(n: i64) -> Self {
        let s = n / 1_000_000_000;
        Time {
            hour: (s / 3600) as u8,
            minute: (s / 60 % 60) as u8,
            second: (s % 60) as u8,
            nanos: (n % 1_000_000_000) as u32,
        }
    }

    fn valid(&self) -> bool {
        self.hour < 24 && self.minute < 60 && self.second < 60 && self.nanos < 1_000_000_000
    }
}

impl DateTime {
    /// Nanoseconds since the Unix epoch, reading the value as UTC.
    pub fn unix_nanos(&self) -> i128 {
        (self.date.days() - UNIX_DAYS) as i128 * DAY_NANOS as i128 + self.time.nanos_of_day() as i128
    }

    /// The UTC date and time `nanos` after the Unix epoch, if in range.
    pub fn from_unix_nanos(nanos: i128) -> Option<Self> {
        let days = nanos.div_euclid(DAY_NANOS as i128) as i64;
        let rem = nanos.rem_euclid(DAY_NANOS as i128) as i64;
        Some(DateTime { date: Date::from_days(days + UNIX_DAYS)?, time: Time::from_nanos(rem) })
    }

    fn valid(&self) -> bool {
        self.date.valid() && self.time.valid()
    }
}

impl DateTimeOffset {
    /// The instant, in UTC.
    pub fn to_utc(&self) -> DateTime {
        DateTime::from_unix_nanos(self.local.unix_nanos() - self.offset_minutes as i128 * 60_000_000_000)
            .unwrap_or(self.local)
    }
}

/// Reads a `time`'s value: `n` bytes little-endian, in units of
/// 10^-scale seconds; `n` follows from the scale.
fn time_of_day(v: &[u8], scale: u8) -> Option<(i64, usize)> {
    let size = match scale {
        0..=2 => 3,
        3 | 4 => 4,
        5..=7 => 5,
        _ => return None,
    };
    let b = v.get(..size)?;
    let u = b.iter().rev().fold(0u64, |u, &x| u << 8 | x as u64);
    let unit = 10i64.pow(9 - scale as u32);
    let n = (u as i64).checked_mul(unit)?;
    (n < DAY_NANOS).then_some((n, size))
}

fn days3(v: &[u8]) -> Option<i64> {
    match *v {
        [a, b, c] => Some(a as i64 | (b as i64) << 8 | (c as i64) << 16),
        _ => None,
    }
}

/// The date and time of a temporal value, and its offset in minutes for a
/// `datetimeoffset` (whose date and time are then UTC).
fn decode_temporal(t: &TypeInfo, v: &[u8]) -> Option<(i64, i64, i16)> {
    match t.kind {
        Kind::DateTime => match *v {
            [a, b, c, d] => {
                let days = u16::from_le_bytes([a, b]) as i64;
                let minutes = u16::from_le_bytes([c, d]) as i64;
                Some((DAYS_1900 + days, minutes * 60_000_000_000, 0))
            }
            [a, b, c, d, e, f, g, h] => {
                let days = i32::from_le_bytes([a, b, c, d]) as i64;
                let ticks = u32::from_le_bytes([e, f, g, h]) as i64;
                // A tick is 1/300 of a second, rounded to the millisecond as
                // SQL Server displays it.
                let ms = (ticks * 10 + 1) / 3;
                Some((DAYS_1900 + days, ms * 1_000_000, 0))
            }
            _ => None,
        },
        Kind::Date => Some((days3(v)?, 0, 0)),
        Kind::Time => {
            let (n, size) = time_of_day(v, t.scale)?;
            (size == v.len()).then_some((0, n, 0))
        }
        Kind::DateTime2 => {
            let (n, size) = time_of_day(v, t.scale)?;
            Some((days3(v.get(size..)?)?, n, 0))
        }
        Kind::DateTimeOffset => {
            let (n, size) = time_of_day(v, t.scale)?;
            let rest = v.get(size..)?;
            let (d, o) = rest.split_at_checked(3)?;
            let &[o0, o1] = o else { return None };
            Some((days3(d)?, n, i16::from_le_bytes([o0, o1])))
        }
        _ => None,
    }
}

fn temporal<T>(t: &TypeInfo, raw: &[u8]) -> Result<DateTimeOffset> {
    let (days, nanos, offset) = decode_temporal(t, raw).ok_or_else(|| match t.kind {
        Kind::DateTime | Kind::Date | Kind::Time | Kind::DateTime2 | Kind::DateTimeOffset => {
            bad::<T>(t, "malformed date or time")
        }
        _ => wrong::<T>(t),
    })?;
    let utc = DateTime {
        date: Date::from_days(days).ok_or_else(|| bad::<T>(t, "date out of range"))?,
        time: Time::from_nanos(nanos),
    };
    if offset == 0 {
        return Ok(DateTimeOffset { local: utc, offset_minutes: 0 });
    }
    let local = DateTime::from_unix_nanos(utc.unix_nanos() + offset as i128 * 60_000_000_000)
        .ok_or_else(|| bad::<T>(t, "date out of range"))?;
    Ok(DateTimeOffset { local, offset_minutes: offset })
}

/// Five bytes of 100 ns since midnight.
fn put_time7(out: &mut Vec<u8>, t: &Time) {
    let ticks = (t.nanos_of_day() / 100) as u64;
    out.extend_from_slice(ticks.to_le_bytes().get(..5).unwrap_or_default());
}

fn put_days(out: &mut Vec<u8>, d: &Date) {
    let days = d.days() as u32;
    out.extend_from_slice(days.to_le_bytes().get(..3).unwrap_or_default());
}

fn invalid(type_name: &'static str) -> Error {
    Error::conversion(ty::DATETIME2N, type_name, "not a valid date or time")
}

impl ToSql for Date {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if !self.valid() {
            return Err(invalid("Date"));
        }
        p.put(b"date", &[ty::DATEN, 3]);
        put_days(p.out, self);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"date", &[ty::DATEN, 0]);
        Ok(())
    }
}

impl ToSql for Time {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if !self.valid() {
            return Err(invalid("Time"));
        }
        p.put(b"time(7)", &[ty::TIMEN, 7, 5]);
        put_time7(p.out, self);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"time(7)", &[ty::TIMEN, 7, 0]);
        Ok(())
    }
}

impl ToSql for DateTime {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if !self.valid() {
            return Err(invalid("DateTime"));
        }
        p.put(b"datetime2(7)", &[ty::DATETIME2N, 7, 8]);
        put_time7(p.out, &self.time);
        put_days(p.out, &self.date);
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"datetime2(7)", &[ty::DATETIME2N, 7, 0]);
        Ok(())
    }
}

impl ToSql for DateTimeOffset {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        if !self.local.valid() || !(-840..=840).contains(&self.offset_minutes) {
            return Err(invalid("DateTimeOffset"));
        }
        let utc = self.to_utc();
        if !utc.valid() {
            return Err(invalid("DateTimeOffset"));
        }
        p.put(b"datetimeoffset(7)", &[ty::DATETIMEOFFSETN, 7, 10]);
        put_time7(p.out, &utc.time);
        put_days(p.out, &utc.date);
        p.out.extend_from_slice(&self.offset_minutes.to_le_bytes());
        Ok(())
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        p.put(b"datetimeoffset(7)", &[ty::DATETIMEOFFSETN, 7, 0]);
        Ok(())
    }
}

impl ToSql for SystemTime {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        let nanos = match self.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_nanos() as i128,
            Err(e) => -(e.duration().as_nanos() as i128),
        };
        DateTime::from_unix_nanos(nanos).ok_or_else(|| invalid("SystemTime"))?.to_sql(p)
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        DateTime::to_null(p)
    }
}

impl FromSql<'_> for DateTime {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        temporal::<DateTime>(t, raw).map(|v| v.local)
    }
}

impl FromSql<'_> for DateTimeOffset {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.kind {
            Kind::DateTimeOffset => temporal::<DateTimeOffset>(t, raw),
            _ => Err(wrong::<DateTimeOffset>(t)),
        }
    }
}

impl FromSql<'_> for Date {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.kind {
            Kind::Time => Err(wrong::<Date>(t)),
            _ => temporal::<Date>(t, raw).map(|v| v.local.date),
        }
    }
}

impl FromSql<'_> for Time {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        match t.kind {
            Kind::Date => Err(wrong::<Time>(t)),
            _ => temporal::<Time>(t, raw).map(|v| v.local.time),
        }
    }
}

impl FromSql<'_> for SystemTime {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        let n = temporal::<SystemTime>(t, raw)?.to_utc().unix_nanos();
        let a = n.unsigned_abs();
        let d = Duration::new((a / 1_000_000_000) as u64, (a % 1_000_000_000) as u32);
        Ok(if n >= 0 { UNIX_EPOCH + d } else { UNIX_EPOCH - d })
    }
}

impl ToSql for Duration {
    /// A time of day: a duration under 24 hours.
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        let n = self.as_nanos();
        if n >= DAY_NANOS as u128 {
            return Err(Error::conversion(ty::TIMEN, "Duration", "a time of day must be under 24 hours"));
        }
        Time::from_nanos(n as i64).to_sql(p)
    }
    fn to_null(p: &mut Param<'_>) -> Result<()> {
        Time::to_null(p)
    }
}

impl FromSql<'_> for Duration {
    fn from_sql(t: &TypeInfo, raw: &[u8]) -> Result<Self> {
        Time::from_sql(t, raw).map(|v| Duration::from_nanos(v.nanos_of_day() as u64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calendar() {
        assert_eq!(Date { year: 1970, month: 1, day: 1 }.days(), UNIX_DAYS);
        assert_eq!(Date { year: 1900, month: 1, day: 1 }.days(), DAYS_1900);
        assert_eq!(Date { year: 1, month: 1, day: 1 }.days(), 0);
        for days in [0, 1, 59, 60, 365, 719_162, 3_652_058] {
            assert_eq!(Date::from_days(days).unwrap().days(), days);
        }
        assert_eq!(Date::from_days(3_652_058), Some(Date { year: 9999, month: 12, day: 31 }));
        assert_eq!(Date::from_days(3_652_059), None);
        assert!(!Date { year: 2023, month: 2, day: 29 }.valid());
        assert!(Date { year: 2024, month: 2, day: 29 }.valid());
    }

    #[test]
    fn decimals() {
        for s in ["0", "1", "-1", "123.4500", "-0.001", "99999999999999999999999999999999999999"] {
            assert_eq!(s.parse::<Decimal>().unwrap().to_string(), s);
        }
        assert!("1e5".parse::<Decimal>().is_err());
        assert!("999999999999999999999999999999999999999".parse::<Decimal>().is_err());
        assert_eq!(Decimal::new(-1250, 2).to_f64(), -12.5);
        assert_eq!(Decimal::new(1200, 2).to_integral(), Some(12));
        assert_eq!(Decimal::new(1201, 2).to_integral(), None);
    }

    #[test]
    fn guids() {
        let g: Guid = "6F9619FF-8B86-D011-B42D-00C04FC964FF".parse().unwrap();
        assert_eq!(g.to_string(), "6F9619FF-8B86-D011-B42D-00C04FC964FF");
        assert_eq!(Guid::swap(&Guid::swap(&g.0)), g.0);
        assert!("6F9619FF-8B86".parse::<Guid>().is_err());
    }

    #[test]
    fn cp1252() {
        let mut out = Vec::new();
        let latin1 = Collation([0x09, 0x04, 0xd0, 0x00, 0x34]);
        assert_eq!(char_to_utf8(b"abc", latin1, &mut out), Ok(false));
        assert_eq!(char_to_utf8(&[b'c', 0xe9, 0x80], latin1, &mut out), Ok(true));
        assert_eq!(std::str::from_utf8(&out).unwrap(), "c\u{e9}\u{20ac}");
    }
}
