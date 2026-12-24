//! Values: those of a query's result, read in place, and the JSON values
//! bind parameters are sent as.

use crate::error::{Error, Result};
use std::io::Write as _;

/// A value of a query's result, borrowing the batch it came in.
///
/// Whole numbers are [`Value::Int`] (if they fit in an `i64`), other
/// numbers [`Value::Double`]; strings [`Value::Str`]; arrays and objects
/// [`Value::Json`], their JSON as the server wrote it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// null.
    Null,
    /// A `boolean`.
    Bool(bool),
    /// A whole number.
    Int(i64),
    /// Any other number.
    Double(f64),
    /// Text.
    Str(&'a str),
    /// An array or object, as JSON.
    Json(&'a str),
}

impl Value<'_> {
    /// The value's kind, for errors.
    pub fn kind(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Int(_) => "integer",
            Value::Double(_) => "number",
            Value::Str(_) => "string",
            Value::Json(_) => "array or object",
        }
    }

    /// Whether the value is null.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

/// A type a cell converts to.
pub trait FromValue<'a>: Sized {
    /// Converts the value.
    fn from_value(v: Value<'a>) -> Result<Self>;
}

fn mismatch<T>(v: &Value<'_>, rust: &'static str) -> Result<T> {
    if v.is_null() {
        return Err(Error::conversion("null", rust, "the value is null; take an Option"));
    }
    Err(Error::conversion(v.kind(), rust, "the types do not match"))
}

impl<'a> FromValue<'a> for Value<'a> {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        Ok(v)
    }
}

impl<'a, T: FromValue<'a>> FromValue<'a> for Option<T> {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Null => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

impl FromValue<'_> for bool {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Bool(b) => Ok(b),
            v => mismatch(&v, "bool"),
        }
    }
}

macro_rules! from_int {
    ($($t:ty),*) => {$(
        impl FromValue<'_> for $t {
            #[inline]
            fn from_value(v: Value<'_>) -> Result<Self> {
                match v {
                    Value::Int(n) => <$t>::try_from(n)
                        .map_err(|_| Error::conversion("integer", stringify!($t), "out of range")),
                    Value::Double(f) => whole(f)
                        .and_then(|n| <$t>::try_from(n).ok())
                        .ok_or_else(|| Error::conversion("number", stringify!($t), "not a whole number in range")),
                    v => mismatch(&v, stringify!($t)),
                }
            }
        }
    )*};
}
from_int!(i8, i16, i32, u8, u16, u32, u64, isize, usize);

/// A number written with a fraction or exponent that is a whole number in
/// `i64`'s range, such as `3.0` or `1e3`, as one.
fn whole(f: f64) -> Option<i64> {
    // 2^63 is the first double out of range.
    (f.fract() == 0.0 && (-9.223_372_036_854_776e18..9.223_372_036_854_776e18).contains(&f)).then_some(f as i64)
}

impl FromValue<'_> for i64 {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Int(n) => Ok(n),
            Value::Double(f) => {
                whole(f).ok_or_else(|| Error::conversion("number", "i64", "not a whole number in range"))
            }
            v => mismatch(&v, "i64"),
        }
    }
}

impl FromValue<'_> for f64 {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        match v {
            Value::Double(f) => Ok(f),
            Value::Int(n) => Ok(n as f64),
            v => mismatch(&v, "f64"),
        }
    }
}

impl FromValue<'_> for f32 {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        f64::from_value(v).map(|f| f as f32)
    }
}

impl<'a> FromValue<'a> for &'a str {
    #[inline]
    fn from_value(v: Value<'a>) -> Result<Self> {
        match v {
            Value::Str(s) | Value::Json(s) => Ok(s),
            v => mismatch(&v, "&str"),
        }
    }
}

impl FromValue<'_> for String {
    #[inline]
    fn from_value(v: Value<'_>) -> Result<Self> {
        <&str>::from_value(v).map(str::to_owned)
    }
}

/// Appends `s` as a JSON string, quoted and escaped.
#[inline]
pub(crate) fn json_string(out: &mut Vec<u8>, s: &str) {
    json_bytes(out, s.as_bytes());
}

/// Appends the text `b` as a JSON string, quoted and escaped; what is not
/// UTF-8 stays so, for the caller to check once.
pub(crate) fn json_bytes(out: &mut Vec<u8>, b: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    let mut start = 0;
    for (i, &c) in b.iter().enumerate() {
        let esc: &[u8] = match c {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0..=0x1f => b"",
            _ => continue,
        };
        out.extend_from_slice(b.get(start..i).unwrap_or_default());
        if esc.is_empty() {
            out.extend_from_slice(b"\\u00");
            out.push(HEX.get(usize::from(c >> 4)).copied().unwrap_or(b'0'));
            out.push(HEX.get(usize::from(c & 15)).copied().unwrap_or(b'0'));
        } else {
            out.extend_from_slice(esc);
        }
        start = i + 1;
    }
    out.extend_from_slice(b.get(start..).unwrap_or_default());
    out.push(b'"');
}

/// Appends a float as JSON; NaN and the infinities have no JSON form.
pub(crate) fn json_float(out: &mut Vec<u8>, f: f64) -> Result<()> {
    if !f.is_finite() {
        return Err(Error::conversion("number", "f64", "NaN and infinities cannot be sent"));
    }
    let _ = write!(out, "{f:?}");
    Ok(())
}

/// A value that can be sent as a bind parameter or written in a document:
/// written as JSON.
pub trait ToJson {
    /// Writes the value as JSON.
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()>;
}

impl<T: ToJson + ?Sized> ToJson for &T {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        (**self).write_json(out)
    }
}

impl<T: ToJson> ToJson for Option<T> {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Some(v) => v.write_json(out),
            None => {
                out.extend_from_slice(b"null");
                Ok(())
            }
        }
    }
}

impl ToJson for bool {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(if *self { b"true" } else { b"false" });
        Ok(())
    }
}

macro_rules! to_int {
    ($($t:ty),*) => {$(
        impl ToJson for $t {
            #[inline]
            fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
                let _ = write!(out, "{self}");
                Ok(())
            }
        }
    )*};
}
to_int!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl ToJson for f64 {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        json_float(out, *self)
    }
}

impl ToJson for f32 {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        json_float(out, f64::from(*self))
    }
}

impl ToJson for str {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        json_string(out, self);
        Ok(())
    }
}

impl ToJson for String {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        json_string(out, self);
        Ok(())
    }
}

impl<T: ToJson> ToJson for [T] {
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        out.push(b'[');
        for (i, v) in self.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            v.write_json(out)?;
        }
        out.push(b']');
        Ok(())
    }
}

impl<T: ToJson, const N: usize> ToJson for [T; N] {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().write_json(out)
    }
}

impl<T: ToJson> ToJson for Vec<T> {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        self.as_slice().write_json(out)
    }
}

/// JSON text sent as it is, such as an object for a bind parameter:
/// `Json(r#"{"a":1}"#)`. It is not checked: it must be one valid JSON
/// value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Json<'a>(pub &'a str);

impl ToJson for Json<'_> {
    #[inline]
    fn write_json(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.0.trim().is_empty() {
            return Err(Error::Usage("empty JSON"));
        }
        out.extend_from_slice(self.0.as_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn params() {
        let mut out = Vec::new();
        "a\"\n\u{1}".write_json(&mut out).unwrap();
        out.push(b',');
        (-5i64).write_json(&mut out).unwrap();
        out.push(b',');
        1.5f64.write_json(&mut out).unwrap();
        out.push(b',');
        None::<i32>.write_json(&mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), r#""a\"\n\u0001",-5,1.5,null"#);
        assert!(f64::NAN.write_json(&mut Vec::new()).is_err());
        let mut out = Vec::new();
        [1, 2].write_json(&mut out).unwrap();
        vec!["a"].write_json(&mut out).unwrap();
        Json("{}").write_json(&mut out).unwrap();
        assert_eq!(out, br#"[1,2]["a"]{}"#);
        assert_eq!(i64::from_value(Value::Double(12.0)).unwrap(), 12);
        assert_eq!(u8::from_value(Value::Double(255.0)).unwrap(), 255);
        assert!(u8::from_value(Value::Double(256.0)).is_err());
        assert!(i64::from_value(Value::Double(1.5)).is_err());
        assert!(i64::from_value(Value::Double(f64::NAN)).is_err());
        assert!(i64::from_value(Value::Double(9.3e18)).is_err());
    }
}
