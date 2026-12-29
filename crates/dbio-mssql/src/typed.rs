//! A parameter sent as a stated SQL type.
//!
//! The driver declares each parameter by its Rust type: `nvarchar(4000)`
//! for a string, `decimal(38,s)` for a [`Decimal`](crate::Decimal),
//! `datetime2(7)` for a [`DateTime`](crate::DateTime). SQL Server converts
//! that to what a column holds, except where it cannot see the value: a
//! column under Always Encrypted takes only a parameter of its exact type,
//! as ADO.NET's `SqlParameter.Size`, `Precision` and `Scale` say. [`Typed`]
//! names that type, and the value is converted to it here before it is
//! sent (rounded as SQL Server rounds, refused if it does not fit).

use crate::error::{Error, Result};
use crate::proto::types as ty;
use crate::types::{Collation, Param, ToSql};

/// A value sent as the SQL type named, such as `nvarchar(50)`,
/// `decimal(10,2)`, `datetime2(3)`, `varchar(20)`, `money`, `smallint` or
/// `datetime`.
///
/// ```no_run
/// # use dbio_mssql::{Conn, Decimal, Typed};
/// # fn f(c: &mut Conn, amount: Decimal) -> dbio_mssql::Result<()> {
/// c.execute(
///     "UPDATE accounts SET balance = @p1 WHERE code = @p2",
///     &(Typed::new(&amount, "decimal(10,2)"), Typed::new("A-1", "nvarchar(20)")),
/// )?;
/// # Ok(()) }
/// ```
///
/// Strings go as `nvarchar`, `nchar`, or as `varchar` and `char` when they
/// are ASCII; bytes as `varbinary` or `binary`; integers as any integer
/// type, `decimal` or `money`; a [`Decimal`](crate::Decimal) as `decimal`,
/// `numeric`, `money` or `smallmoney`; floats as `float` or `real`; a
/// [`DateTime`](crate::DateTime) as `datetime2(s)`, `datetime` or
/// `smalldatetime`; a [`Time`](crate::Time) as `time(s)` and a
/// [`DateTimeOffset`](crate::DateTimeOffset) as `datetimeoffset(s)`. Any
/// other type name changes only the declaration.
#[derive(Clone, Copy, Debug)]
pub struct Typed<'a, T: ?Sized> {
    value: &'a T,
    sql_type: &'a str,
    collation: Option<Collation>,
}

impl<'a, T: ToSql + ?Sized> Typed<'a, T> {
    /// `value`, sent as `sql_type`.
    pub fn new(value: &'a T, sql_type: &'a str) -> Self {
        Typed { value, sql_type, collation: None }
    }

    /// Sends text with this collation, for a `char` or `varchar` column
    /// under Always Encrypted, which takes only its own: read it from the
    /// column, as [`TypeInfo::collation`](crate::TypeInfo::collation).
    pub fn collation(mut self, collation: Collation) -> Self {
        self.collation = Some(collation);
        self
    }
}

/// What a type name asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    /// An integer of this many bytes.
    Int(u8),
    /// `real` (4) or `float` (8).
    Float(u8),
    /// Text: the length in characters (`None` for `max`), whether
    /// national, whether fixed.
    Text(Option<u16>, bool, bool),
    /// Bytes: the length (`None` for `max`), whether fixed.
    Bin(Option<u16>, bool),
    /// `decimal` or `numeric`: precision, scale and the type code.
    Dec(u8, u8, u8),
    /// `money` (8) or `smallmoney` (4).
    Money(u8),
    /// `time`, `datetime2` or `datetimeoffset` and its scale.
    Temporal(u8, u8),
    /// `datetime` (8) or `smalldatetime` (4).
    DateTime(u8),
    /// Anything else: only the declaration changes.
    Keep,
}

fn bad_type() -> Error {
    Error::Config("Typed: a type name such as nvarchar(50) or decimal(10,2)")
}

fn num(s: &str) -> Result<u16> {
    s.trim().parse::<u16>().map_err(|_| bad_type())
}

fn parse(sql_type: &str) -> Result<Target> {
    let t = sql_type.trim();
    if t.is_empty() || !t.bytes().all(|b| b.is_ascii_alphanumeric() || b"(), _".contains(&b)) {
        return Err(bad_type());
    }
    let (name, args) = match t.find('(') {
        Some(i) => {
            let rest = t.get(i + 1..).ok_or_else(bad_type)?.trim_end();
            (t.get(..i).unwrap_or_default().trim(), Some(rest.strip_suffix(')').ok_or_else(bad_type)?))
        }
        None => (t, None),
    };
    let is = |n: &str| name.eq_ignore_ascii_case(n);
    let len = |max: u16| -> Result<Option<u16>> {
        match args {
            None => Ok(Some(1)),
            Some(a) if a.trim().eq_ignore_ascii_case("max") => Ok(None),
            Some(a) => {
                let n = num(a)?;
                if n == 0 || n > max {
                    return Err(bad_type());
                }
                Ok(Some(n))
            }
        }
    };
    let scale = |default: u16, max: u16| -> Result<u8> {
        let s = args.map_or(Ok(default), num)?;
        if s > max {
            return Err(bad_type());
        }
        Ok(s as u8)
    };
    Ok(match () {
        _ if is("tinyint") => Target::Int(1),
        _ if is("smallint") => Target::Int(2),
        _ if is("int") || is("integer") => Target::Int(4),
        _ if is("bigint") => Target::Int(8),
        _ if is("real") => Target::Float(4),
        _ if is("float") => match args.map(num).transpose()? {
            Some(n) if n <= 24 => Target::Float(4),
            _ => Target::Float(8),
        },
        _ if is("nvarchar") => Target::Text(len(4000)?, true, false),
        _ if is("nchar") => Target::Text(len(4000)?.map(Some).ok_or_else(bad_type)?, true, true),
        _ if is("varchar") => Target::Text(len(8000)?, false, false),
        _ if is("char") => Target::Text(len(8000)?.map(Some).ok_or_else(bad_type)?, false, true),
        _ if is("varbinary") => Target::Bin(len(8000)?, false),
        _ if is("binary") => Target::Bin(len(8000)?.map(Some).ok_or_else(bad_type)?, true),
        _ if is("decimal") || is("numeric") || is("dec") => {
            let (p, s) = match args {
                None => (18, 0),
                Some(a) => match a.split_once(',') {
                    Some((p, s)) => (num(p)?, num(s)?),
                    None => (num(a)?, 0),
                },
            };
            if !(1..=38).contains(&p) || s > p {
                return Err(bad_type());
            }
            Target::Dec(p as u8, s as u8, if is("numeric") { ty::NUMERICN } else { ty::DECIMALN })
        }
        _ if is("money") => Target::Money(8),
        _ if is("smallmoney") => Target::Money(4),
        _ if is("time") => Target::Temporal(ty::TIMEN, scale(7, 7)?),
        _ if is("datetime2") => Target::Temporal(ty::DATETIME2N, scale(7, 7)?),
        _ if is("datetimeoffset") => Target::Temporal(ty::DATETIMEOFFSETN, scale(7, 7)?),
        _ if is("datetime") => Target::DateTime(8),
        _ if is("smalldatetime") => Target::DateTime(4),
        _ => Target::Keep,
    })
}

impl<T: ToSql + ?Sized> ToSql for Typed<'_, T> {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        let target = parse(self.sql_type)?;
        let d0 = p.decl.len();
        let o0 = p.out.len();
        self.value.to_sql(p)?;
        p.decl.truncate(d0);
        p.decl.extend_from_slice(self.sql_type.trim().as_bytes());
        convert(target, p.out, o0)?;
        if let (Target::Text(..), Some(c)) = (target, self.collation) {
            p.out.get_mut(o0 + 3..o0 + 8).ok_or_else(|| cannot("a value cut short"))?.copy_from_slice(&c.0);
        }
        Ok(())
    }
}

#[cold]
fn cannot(why: &'static str) -> Error {
    Error::conversion(0, "Typed", why)
}

fn get(out: &[u8], i: usize) -> Result<u8> {
    out.get(i).copied().ok_or_else(|| cannot("a value cut short"))
}

fn u16_at(out: &[u8], i: usize) -> Result<u16> {
    Ok(u16::from_le_bytes([get(out, i)?, get(out, i + 1)?]))
}

/// A number as the parameter's value holds it: a magnitude, a sign and
/// a scale.
struct Num {
    neg: bool,
    mag: u128,
    scale: u8,
}

/// Reads an integer or decimal value at `out[o0..]`; `None` for NULL.
fn read_num(out: &[u8], o0: usize) -> Result<Option<Num>> {
    match get(out, o0)? {
        ty::INTN => {
            let n = get(out, o0 + 2)? as usize;
            if n == 0 {
                return Ok(None);
            }
            let b = out.get(o0 + 3..o0 + 3 + n).ok_or_else(|| cannot("a value cut short"))?;
            let v: i128 = match n {
                1 => i128::from(get(b, 0)?),
                2 => i128::from(i16::from_le_bytes([get(b, 0)?, get(b, 1)?])),
                4 => i128::from(i32::from_le_bytes(b.try_into().map_err(|_| cannot("a value cut short"))?)),
                8 => i128::from(i64::from_le_bytes(b.try_into().map_err(|_| cannot("a value cut short"))?)),
                _ => return Err(cannot("an integer of an odd width")),
            };
            Ok(Some(Num { neg: v < 0, mag: v.unsigned_abs(), scale: 0 }))
        }
        ty::DECIMALN | ty::NUMERICN => {
            let scale = get(out, o0 + 3)?;
            let n = get(out, o0 + 4)? as usize;
            if n == 0 {
                return Ok(None);
            }
            let sign = get(out, o0 + 5)?;
            let m = out.get(o0 + 6..o0 + 5 + n).ok_or_else(|| cannot("a value cut short"))?;
            if m.len() > 16 {
                return Err(cannot("a decimal too wide"));
            }
            let mut b = [0u8; 16];
            b.get_mut(..m.len()).ok_or_else(|| cannot("a decimal too wide"))?.copy_from_slice(m);
            Ok(Some(Num { neg: sign == 0, mag: u128::from_le_bytes(b), scale }))
        }
        _ => Err(cannot("a value that is not a number")),
    }
}

/// `mag / 10^from` at scale `to`, rounded half away from zero.
fn rescale(mag: u128, from: u8, to: u8) -> Result<u128> {
    let p = |n: u8| 10u128.checked_pow(u32::from(n)).ok_or_else(|| cannot("out of range"));
    if to >= from {
        mag.checked_mul(p(to - from)?).ok_or_else(|| cannot("out of range"))
    } else {
        let d = p(from - to)?;
        let q = mag / d;
        Ok(if mag % d >= d / 2 { q + 1 } else { q })
    }
}

/// The bytes a decimal of precision `p` takes, its sign included.
fn dec_len(p: u8) -> u8 {
    match p {
        0..=9 => 5,
        10..=19 => 9,
        20..=28 => 13,
        _ => 17,
    }
}

/// The bytes a `time` of `scale` takes on the wire.
fn time_len(scale: u8) -> usize {
    match scale {
        0..=2 => 3,
        3..=4 => 4,
        _ => 5,
    }
}

const TICKS_PER_DAY: u64 = 864_000_000_000;
/// Days from 0001-01-01 to 1900-01-01.
const DAYS_TO_1900: i64 = 693_595;

fn convert(target: Target, out: &mut Vec<u8>, o0: usize) -> Result<()> {
    let code = get(out, o0)?;
    match target {
        Target::Keep => Ok(()),
        Target::Int(w) => {
            let v = read_num(out, o0)?;
            out.truncate(o0);
            let Some(v) = v else {
                out.extend_from_slice(&[ty::INTN, w, 0]);
                return Ok(());
            };
            if v.scale != 0 {
                return Err(cannot("a fraction for an integer type"));
            }
            let x = i128::try_from(v.mag).map_err(|_| cannot("out of range"))?;
            let x = if v.neg { -x } else { x };
            let ok = match w {
                1 => (0..=255).contains(&x),
                2 => i16::try_from(x).is_ok(),
                4 => i32::try_from(x).is_ok(),
                _ => i64::try_from(x).is_ok(),
            };
            if !ok {
                return Err(cannot("out of range for the integer type"));
            }
            out.extend_from_slice(&[ty::INTN, w, w]);
            out.extend_from_slice((x as i64).to_le_bytes().get(..w as usize).unwrap_or_default());
            Ok(())
        }
        Target::Float(w) => {
            if code != ty::FLTN {
                return Err(cannot("a value that is not a float"));
            }
            let n = get(out, o0 + 2)? as usize;
            let v = match n {
                0 => None,
                4 => Some(f64::from(f32::from_le_bytes(
                    out.get(o0 + 3..o0 + 7)
                        .and_then(|b| b.try_into().ok())
                        .ok_or_else(|| cannot("a value cut short"))?,
                ))),
                8 => Some(f64::from_le_bytes(
                    out.get(o0 + 3..o0 + 11)
                        .and_then(|b| b.try_into().ok())
                        .ok_or_else(|| cannot("a value cut short"))?,
                )),
                _ => return Err(cannot("a float of an odd width")),
            };
            out.truncate(o0);
            match v {
                None => out.extend_from_slice(&[ty::FLTN, w, 0]),
                Some(v) if w == 4 => {
                    out.extend_from_slice(&[ty::FLTN, 4, 4]);
                    out.extend_from_slice(&(v as f32).to_le_bytes());
                }
                Some(v) => {
                    out.extend_from_slice(&[ty::FLTN, 8, 8]);
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            Ok(())
        }
        Target::Text(n, national, fixed) => {
            if code != ty::NVARCHAR {
                return Err(cannot("a value that is not text"));
            }
            let code = match (national, fixed) {
                (true, false) => ty::NVARCHAR,
                (true, true) => ty::NCHAR,
                (false, false) => ty::BIGVARCHAR,
                (false, true) => ty::BIGCHAR,
            };
            if let Some(o) = out.get_mut(o0) {
                *o = code;
            }
            if !national {
                narrow(out, o0)?;
            }
            let unit = if national { 2 } else { 1 };
            sized(out, o0, o0 + 8, n.map(|n| u32::from(n) * unit))
        }
        Target::Bin(n, fixed) => {
            if code != ty::BIGVARBINARY {
                return Err(cannot("a value that is not bytes"));
            }
            if let Some(o) = out.get_mut(o0) {
                *o = if fixed { ty::BIGBINARY } else { ty::BIGVARBINARY };
            }
            sized(out, o0, o0 + 3, n.map(u32::from))
        }
        Target::Dec(p, s, code) => {
            let v = read_num(out, o0)?;
            out.truncate(o0);
            let len = dec_len(p);
            let Some(v) = v else {
                out.extend_from_slice(&[code, len, p, s, 0]);
                return Ok(());
            };
            let m = rescale(v.mag, v.scale, s)?;
            if m >= 10u128.pow(u32::from(p)) {
                return Err(cannot("more digits than the decimal's precision"));
            }
            out.extend_from_slice(&[code, len, p, s, len, u8::from(!v.neg || m == 0)]);
            out.extend_from_slice(m.to_le_bytes().get(..len as usize - 1).unwrap_or_default());
            Ok(())
        }
        Target::Money(w) => {
            let v = read_num(out, o0)?;
            out.truncate(o0);
            let Some(v) = v else {
                out.extend_from_slice(&[ty::MONEYN, w, 0]);
                return Ok(());
            };
            let m = i64::try_from(rescale(v.mag, v.scale, 4)?).map_err(|_| cannot("out of range for money"))?;
            let m = if v.neg { -m } else { m };
            if w == 4 {
                let m = i32::try_from(m).map_err(|_| cannot("out of range for smallmoney"))?;
                out.extend_from_slice(&[ty::MONEYN, 4, 4]);
                out.extend_from_slice(&m.to_le_bytes());
            } else {
                out.extend_from_slice(&[ty::MONEYN, 8, 8]);
                out.extend_from_slice(&((m >> 32) as i32).to_le_bytes());
                out.extend_from_slice(&(m as u32).to_le_bytes());
            }
            Ok(())
        }
        Target::Temporal(want, s) => {
            if code != want {
                return Err(cannot("a value of another date or time type"));
            }
            let from = get(out, o0 + 1)?;
            let n = get(out, o0 + 2)? as usize;
            if let Some(o) = out.get_mut(o0 + 1) {
                *o = s;
            }
            if n == 0 {
                return Ok(());
            }
            let w = time_len(from);
            let t = out.get(o0 + 3..o0 + 3 + w).ok_or_else(|| cannot("a value cut short"))?;
            let ticks = t.iter().rev().fold(0u64, |a, &x| a << 8 | u64::from(x));
            // Rounded as SQL Server rounds, unless that would reach midnight.
            let up = 10u64.pow(u32::from(7u8.saturating_sub(s)));
            let down = 10u64.pow(u32::from(7u8.saturating_sub(from)));
            let t7 = ticks.checked_mul(down).ok_or_else(|| cannot("out of range"))?;
            let mut r = (t7 + up / 2) / up;
            if r * up >= TICKS_PER_DAY {
                r = t7 / up;
            }
            let nw = time_len(s);
            let rb = r.to_le_bytes();
            let rest = o0 + 3 + w;
            out.splice(o0 + 3..rest, rb.get(..nw).unwrap_or_default().iter().copied());
            let len = n - w + nw;
            if let Some(o) = out.get_mut(o0 + 2) {
                *o = len as u8;
            }
            Ok(())
        }
        Target::DateTime(w) => {
            if code != ty::DATETIME2N {
                return Err(cannot("a value that is not a DateTime"));
            }
            let scale = get(out, o0 + 1)?;
            let n = get(out, o0 + 2)? as usize;
            if n == 0 {
                out.truncate(o0);
                out.extend_from_slice(&[ty::DATETIMEN, w, 0]);
                return Ok(());
            }
            let tw = time_len(scale);
            let t = out.get(o0 + 3..o0 + 3 + tw).ok_or_else(|| cannot("a value cut short"))?;
            let ticks = t.iter().rev().fold(0u64, |a, &x| a << 8 | u64::from(x))
                * 10u64.pow(u32::from(7u8.saturating_sub(scale)));
            let d = out.get(o0 + 3 + tw..o0 + 6 + tw).ok_or_else(|| cannot("a value cut short"))?;
            let mut days = d.iter().rev().fold(0i64, |a, &x| a << 8 | i64::from(x)) - DAYS_TO_1900;
            out.truncate(o0);
            if w == 8 {
                // Three hundredths of a second.
                let mut t = (ticks * 3 + 50_000) / 100_000;
                if t >= 25_920_000 {
                    days += 1;
                    t = 0;
                }
                let days = i32::try_from(days).map_err(|_| cannot("out of range for datetime"))?;
                if days < -53_690 {
                    return Err(cannot("before 1753 for datetime"));
                }
                out.extend_from_slice(&[ty::DATETIMEN, 8, 8]);
                out.extend_from_slice(&days.to_le_bytes());
                out.extend_from_slice(&(t as u32).to_le_bytes());
            } else {
                // Minutes, 29.998 seconds and below rounded down.
                let mut m = (ticks + 299_990_000) / 600_000_000;
                if m >= 1440 {
                    days += 1;
                    m = 0;
                }
                let days = u16::try_from(days).map_err(|_| cannot("out of range for smalldatetime"))?;
                out.extend_from_slice(&[ty::DATETIMEN, 4, 4]);
                out.extend_from_slice(&days.to_le_bytes());
                out.extend_from_slice(&(m as u16).to_le_bytes());
            }
            Ok(())
        }
    }
}

/// Sets the maximum length (`None`: `max`) of a variable-length value whose
/// TYPE_INFO starts at `out[o0]` and whose length is at `out[at]`, moving
/// between the short form and PLP if need be.
fn sized(out: &mut Vec<u8>, o0: usize, at: usize, max: Option<u32>) -> Result<()> {
    let was = u16_at(out, o0 + 1)?;
    match (max, was == 0xffff) {
        (Some(n), false) => {
            let len = u16_at(out, at)?;
            if len != 0xffff && u32::from(len) > n {
                return Err(cannot("longer than the type"));
            }
            out.get_mut(o0 + 1..o0 + 3)
                .ok_or_else(|| cannot("a value cut short"))?
                .copy_from_slice(&(n as u16).to_le_bytes());
            Ok(())
        }
        (Some(_), true) => {
            let total = out.get(at..at + 8).ok_or_else(|| cannot("a value cut short"))?;
            if total == [0xff; 8] {
                return Err(cannot("NULL of a long type for a short one"));
            }
            Err(cannot("longer than the type"))
        }
        (None, true) => Ok(()),
        (None, false) => {
            let len = u16_at(out, at)?;
            out.get_mut(o0 + 1..o0 + 3).ok_or_else(|| cannot("a value cut short"))?.copy_from_slice(&[0xff, 0xff]);
            if len == 0xffff {
                out.splice(at..at + 2, [0xff; 8]);
            } else {
                let mut head = [0u8; 12];
                head[..8].copy_from_slice(&u64::from(len).to_le_bytes());
                head[8..].copy_from_slice(&u32::from(len).to_le_bytes());
                if len == 0 {
                    // An empty value: its length, then the terminator alone.
                    out.splice(at..at + 2, head[..8].iter().copied());
                } else {
                    out.splice(at..at + 2, head);
                }
                out.extend_from_slice(&[0, 0, 0, 0]);
            }
            Ok(())
        }
    }
}

/// Turns the UTF-16 text of an `nvarchar` value at `out[o0..]` into one byte
/// a character, refusing any character outside ASCII.
fn narrow(out: &mut Vec<u8>, o0: usize) -> Result<()> {
    let at = o0 + 8;
    let max = u16_at(out, o0 + 1)?;
    if max == 0xffff {
        // PLP: the total, then chunks; a single chunk as the driver sends.
        let total = out.get(at..at + 8).ok_or_else(|| cannot("a value cut short"))?;
        if total == [0xff; 8] {
            return Ok(());
        }
        let n = u64::from_le_bytes(total.try_into().map_err(|_| cannot("a value cut short"))?) as usize;
        let data = at + 12;
        squeeze(out, data, n)?;
        out.get_mut(at..at + 8)
            .ok_or_else(|| cannot("a value cut short"))?
            .copy_from_slice(&((n / 2) as u64).to_le_bytes());
        out.get_mut(at + 8..at + 12)
            .ok_or_else(|| cannot("a value cut short"))?
            .copy_from_slice(&((n / 2) as u32).to_le_bytes());
        return Ok(());
    }
    let n = u16_at(out, at)?;
    if n == 0xffff {
        return Ok(());
    }
    squeeze(out, at + 2, n as usize)?;
    out.get_mut(at..at + 2).ok_or_else(|| cannot("a value cut short"))?.copy_from_slice(&(n / 2).to_le_bytes());
    Ok(())
}

/// UTF-16LE at `out[at..at + n]` to ASCII, in place.
fn squeeze(out: &mut Vec<u8>, at: usize, n: usize) -> Result<()> {
    let end = at
        .checked_add(n)
        .filter(|&e| e <= out.len() && n.is_multiple_of(2))
        .ok_or_else(|| cannot("a value cut short"))?;
    for i in 0..n / 2 {
        let lo = get(out, at + 2 * i)?;
        let hi = get(out, at + 2 * i + 1)?;
        if hi != 0 || lo >= 0x80 {
            return Err(cannot("text that is not ASCII for varchar; send it as nvarchar"));
        }
        if let Some(o) = out.get_mut(at + i) {
            *o = lo;
        }
    }
    out.drain(at + n / 2..end);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Date, DateTime, Decimal, Time};

    fn enc(v: &dyn ToSql, t: &str) -> Result<(String, Vec<u8>)> {
        let (mut d, mut o) = (Vec::new(), Vec::new());
        Typed::new(v, t).to_sql(&mut Param { decl: &mut d, out: &mut o })?;
        Ok((String::from_utf8(d).unwrap(), o))
    }

    #[test]
    fn types_parse() {
        assert_eq!(parse("decimal(10,2)").unwrap(), Target::Dec(10, 2, ty::DECIMALN));
        assert_eq!(parse(" NVARCHAR ( MAX ) ").unwrap(), Target::Text(None, true, false));
        assert_eq!(parse("datetime2(3)").unwrap(), Target::Temporal(ty::DATETIME2N, 3));
        assert_eq!(parse("xml").unwrap(), Target::Keep);
        for bad in ["", "nvarchar(0)", "nvarchar(4001)", "decimal(39,0)", "decimal(5,6)", "int; DROP", "nvarchar(5"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn conversions() {
        let (d, o) = enc(&"ab", "nvarchar(50)").unwrap();
        assert_eq!(d, "nvarchar(50)");
        assert_eq!(o, [ty::NVARCHAR, 100, 0, 0, 0, 0, 0, 0, 4, 0, b'a', 0, b'b', 0]);
        let (_, o) = enc(&"ab", "varchar(5)").unwrap();
        assert_eq!(o, [ty::BIGVARCHAR, 5, 0, 0, 0, 0, 0, 0, 2, 0, b'a', b'b']);
        assert!(enc(&"é", "varchar(5)").is_err());
        assert!(enc(&"abcdef", "nvarchar(5)").is_err());
        let (_, o) = enc(&"ab", "nvarchar(max)").unwrap();
        assert_eq!(
            o,
            [ty::NVARCHAR, 0xff, 0xff, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, b'a', 0, b'b', 0, 0, 0, 0, 0]
        );
        let (_, o) = enc(&None::<&str>, "nvarchar(max)").unwrap();
        assert_eq!(o, [ty::NVARCHAR, 0xff, 0xff, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
        let (_, o) = enc(&[1u8, 2].as_slice(), "binary(2)").unwrap();
        assert_eq!(o, [ty::BIGBINARY, 2, 0, 2, 0, 1, 2]);

        let d: Decimal = "-1234.567".parse().unwrap();
        let (decl, o) = enc(&d, "decimal(10,2)").unwrap();
        assert_eq!(decl, "decimal(10,2)");
        assert_eq!(o[..6], [ty::DECIMALN, 9, 10, 2, 9, 0]);
        assert_eq!(u64::from_le_bytes(o[6..14].try_into().unwrap()), 123457);
        assert!(enc(&d, "decimal(5,2)").is_err());
        let (_, o) = enc(&7i32, "decimal(5,1)").unwrap();
        assert_eq!(o, [ty::DECIMALN, 5, 5, 1, 5, 1, 70, 0, 0, 0]);
        let (_, o) = enc(&d, "money").unwrap();
        let m = (i64::from(i32::from_le_bytes(o[3..7].try_into().unwrap())) << 32)
            | i64::from(u32::from_le_bytes(o[7..11].try_into().unwrap()));
        assert_eq!(m, -12_345_670);
        let (_, o) = enc(&300i32, "smallint").unwrap();
        assert_eq!(o, [ty::INTN, 2, 2, 0x2c, 1]);
        assert!(enc(&300i32, "tinyint").is_err());
        let (_, o) = enc(&1.5f64, "real").unwrap();
        assert_eq!(o, [[ty::FLTN, 4, 4].as_slice(), &1.5f32.to_le_bytes()].concat());

        let t = Time { hour: 23, minute: 59, second: 59, nanos: 999_999_900 };
        let (_, o) = enc(&t, "time(3)").unwrap();
        // Rounding up would reach midnight, so it is cut instead.
        assert_eq!(o[..3], [ty::TIMEN, 3, 4]);
        assert_eq!(u32::from_le_bytes(o[3..7].try_into().unwrap()), 86_399_999);
        let dt = DateTime {
            date: Date { year: 1900, month: 1, day: 2 },
            time: Time { hour: 0, minute: 0, second: 1, nanos: 0 },
        };
        let (_, o) = enc(&dt, "datetime").unwrap();
        assert_eq!(o, [ty::DATETIMEN, 8, 8, 1, 0, 0, 0, 44, 1, 0, 0]);
        let (_, o) = enc(&dt, "smalldatetime").unwrap();
        assert_eq!(o, [ty::DATETIMEN, 4, 4, 1, 0, 0, 0]);
        let (_, o) = enc(&dt, "datetime2(0)").unwrap();
        assert_eq!(o[..3], [ty::DATETIME2N, 0, 6]);
    }
}
