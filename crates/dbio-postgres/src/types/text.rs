//! A binary value as PostgreSQL's own text output writes it, so `String`
//! reads any column whatever the format it came in.

use super::geo::decode_points;
use super::net::decode_inet;
use super::range::{multirange_range_of, range_elem_of, split_range};
use super::time::{decode_interval, write_frac, write_interval, write_offset, write_time};
use super::{Oid, array_elem_of, is_text_like, numeric_text, oid};
use dbio_core::buf::Reader;
use std::fmt::Write;

/// Writes the value of type `ty`, sent in binary, as text; `None` if it is
/// malformed or of a type with no text form here.
pub(super) fn write_text(ty: Oid, raw: &[u8], out: &mut String) -> Option<()> {
    match ty {
        oid::BOOL => out.push_str(if *raw.first()? != 0 { "t" } else { "f" }),
        oid::INT2 => {
            let _ = write!(out, "{}", i16::from_be_bytes(raw.try_into().ok()?));
        }
        oid::INT4 => {
            let _ = write!(out, "{}", i32::from_be_bytes(raw.try_into().ok()?));
        }
        oid::INT8 => {
            let _ = write!(out, "{}", i64::from_be_bytes(raw.try_into().ok()?));
        }
        oid::OID => {
            let _ = write!(out, "{}", u32::from_be_bytes(raw.try_into().ok()?));
        }
        oid::FLOAT4 => write_float(out, f64::from(f32::from_be_bytes(raw.try_into().ok()?)), 6, true),
        oid::FLOAT8 => write_float(out, f64::from_be_bytes(raw.try_into().ok()?), 15, false),
        oid::NUMERIC => {
            let mut b = Vec::new();
            numeric_text(raw, &mut b)?;
            out.push_str(std::str::from_utf8(&b).ok()?);
        }
        oid::BYTEA => {
            out.push_str("\\x");
            for b in raw {
                let _ = write!(out, "{b:02x}");
            }
        }
        oid::UUID => {
            let b: [u8; 16] = raw.try_into().ok()?;
            let _ = write!(out, "{}", super::Uuid(b));
        }
        oid::JSONB => match raw.split_first() {
            Some((1, rest)) => out.push_str(std::str::from_utf8(rest).ok()?),
            _ => return None,
        },
        oid::DATE => write_date(out, i32::from_be_bytes(raw.try_into().ok()?)),
        oid::TIMESTAMP | oid::TIMESTAMPTZ => {
            write_timestamp(out, i64::from_be_bytes(raw.try_into().ok()?), ty == oid::TIMESTAMPTZ)
        }
        oid::TIME => write_time(out, i64::from_be_bytes(raw.try_into().ok()?)),
        oid::TIMETZ => {
            let (t, z) = raw.split_at_checked(8)?;
            write_time(out, i64::from_be_bytes(t.try_into().ok()?));
            write_offset(out, i32::from_be_bytes(z.try_into().ok()?).checked_neg()?);
        }
        oid::INTERVAL => write_interval(out, decode_interval(ty, raw).ok()?),
        oid::INET | oid::CIDR => {
            let (v, cidr) = decode_inet(ty, raw).ok()?;
            let _ = write!(out, "{}", v.addr);
            if cidr || v.prefix != if v.addr.is_ipv4() { 32 } else { 128 } {
                let _ = write!(out, "/{}", v.prefix);
            }
        }
        oid::MACADDR | oid::MACADDR8 => {
            if raw.len() != if ty == oid::MACADDR { 6 } else { 8 } {
                return None;
            }
            for (i, b) in raw.iter().enumerate() {
                if i > 0 {
                    out.push(':');
                }
                let _ = write!(out, "{b:02x}");
            }
        }
        oid::POINT | oid::LSEG | oid::BOX | oid::LINE | oid::CIRCLE => {
            let mut r = Reader::new(raw);
            let mut f = [0.0f64; 4];
            let n = match ty {
                oid::POINT => 2,
                oid::LINE | oid::CIRCLE => 3,
                _ => 4,
            };
            if raw.len() != n * 8 {
                return None;
            }
            for v in f.iter_mut().take(n) {
                *v = f64::from_bits(r.i64()? as u64);
            }
            let [a, b, c, d] = f;
            match ty {
                oid::POINT => point(out, a, b),
                oid::LSEG => {
                    out.push('[');
                    point(out, a, b);
                    out.push(',');
                    point(out, c, d);
                    out.push(']');
                }
                oid::BOX => {
                    point(out, a, b);
                    out.push(',');
                    point(out, c, d);
                }
                oid::LINE => {
                    out.push('{');
                    for (i, v) in [a, b, c].into_iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        write_float(out, v, 15, false);
                    }
                    out.push('}');
                }
                _ => {
                    out.push('<');
                    point(out, a, b);
                    out.push(',');
                    write_float(out, c, 15, false);
                    out.push('>');
                }
            }
        }
        oid::PATH | oid::POLYGON => {
            let p = decode_points(ty, raw).ok()?;
            let (open, close) = if p.closed() { ('(', ')') } else { ('[', ']') };
            out.push(open);
            for (i, pt) in p.enumerate() {
                if i > 0 {
                    out.push(',');
                }
                point(out, pt.x, pt.y);
            }
            out.push(close);
        }
        t if is_text_like(t) => out.push_str(std::str::from_utf8(raw).ok()?),
        t => {
            if let Some(elem) = range_elem_of(t) {
                write_range(out, elem, raw)?;
            } else if let Some(range) = multirange_range_of(t) {
                let mut r = Reader::new(raw);
                let n = usize::try_from(r.i32()?).ok()?;
                out.push('{');
                for i in 0..n {
                    if i > 0 {
                        out.push(',');
                    }
                    let len = usize::try_from(r.i32()?).ok()?;
                    write_range(out, range_elem_of(range)?, r.bytes(len)?)?;
                }
                out.push('}');
                if !r.is_empty() {
                    return None;
                }
            } else {
                write_array(out, array_elem_of(t)?, raw)?;
            }
        }
    }
    Some(())
}

fn point(out: &mut String, x: f64, y: f64) {
    out.push('(');
    write_float(out, x, 15, false);
    out.push(',');
    write_float(out, y, 15, false);
    out.push(')');
}

/// As `float8out` and `float4out` write: the shortest text that reads back
/// the same, in exponent form below 1e-4 or from 10 to the type's digits.
fn write_float(out: &mut String, v: f64, digits: i32, single: bool) {
    if v.is_nan() {
        out.push_str("NaN");
        return;
    }
    if v.is_infinite() {
        out.push_str(if v > 0.0 { "Infinity" } else { "-Infinity" });
        return;
    }
    if v == 0.0 {
        out.push_str(if v.is_sign_negative() { "-0" } else { "0" });
        return;
    }
    // The shortest digits, from the type's own precision.
    let e = if single { format!("{:e}", v as f32) } else { format!("{v:e}") };
    let Some((mant, exp)) = e.split_once('e') else { return };
    let Ok(exp) = exp.parse::<i32>() else { return };
    if exp < -4 || exp >= digits {
        let _ = write!(out, "{mant}e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.unsigned_abs());
    } else if single {
        let _ = write!(out, "{}", v as f32);
    } else {
        let _ = write!(out, "{v}");
    }
}

/// Days since 1970-01-01 to year, month, day (proleptic Gregorian).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn write_ymd(out: &mut String, unix_days: i64) -> bool {
    let (y, m, d) = civil(unix_days);
    // Year 0 is 1 BC.
    let bc = y <= 0;
    let _ = write!(out, "{:04}-{m:02}-{d:02}", if bc { 1 - y } else { y });
    bc
}

fn write_date(out: &mut String, d: i32) {
    match d {
        i32::MAX => out.push_str("infinity"),
        i32::MIN => out.push_str("-infinity"),
        d => {
            if write_ymd(out, i64::from(d) + 10_957) {
                out.push_str(" BC");
            }
        }
    }
}

fn write_timestamp(out: &mut String, us: i64, tz: bool) {
    match us {
        i64::MAX => out.push_str("infinity"),
        i64::MIN => out.push_str("-infinity"),
        us => {
            let unix = i128::from(us) + 946_684_800_000_000;
            let days = unix.div_euclid(86_400_000_000) as i64;
            let tod = unix.rem_euclid(86_400_000_000) as i64;
            let bc = write_ymd(out, days);
            out.push(' ');
            let s = tod / 1_000_000;
            let _ = write!(out, "{:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60);
            write_frac(out, tod % 1_000_000);
            if tz {
                out.push_str("+00");
            }
            if bc {
                out.push_str(" BC");
            }
        }
    }
}

fn write_range(out: &mut String, elem: Oid, raw: &[u8]) -> Option<()> {
    let r = split_range::<()>(0, raw).ok()?;
    if r.flags & 0x01 != 0 {
        out.push_str("empty");
        return Some(());
    }
    out.push(if r.flags & 0x02 != 0 { '[' } else { '(' });
    if let Some(b) = r.lower {
        write_quoted(out, elem, b, true)?;
    }
    out.push(',');
    if let Some(b) = r.upper {
        write_quoted(out, elem, b, true)?;
    }
    out.push(if r.flags & 0x04 != 0 { ']' } else { ')' });
    Some(())
}

/// An element of an array or a bound of a range, quoted where its text
/// would be read otherwise.
fn write_quoted(out: &mut String, elem: Oid, raw: &[u8], range: bool) -> Option<()> {
    let mut s = String::new();
    write_text(elem, raw, &mut s)?;
    let delim = if elem == oid::BOX { ';' } else { ',' };
    let special = |c: char| {
        c.is_ascii_whitespace()
            || matches!(c, '"' | '\\')
            || if range { matches!(c, '(' | ')' | '[' | ']' | ',') } else { matches!(c, '{' | '}') || c == delim }
    };
    let quote = s.is_empty() || s.chars().any(special) || (!range && s.eq_ignore_ascii_case("NULL"));
    if !quote {
        out.push_str(&s);
        return Some(());
    }
    out.push('"');
    for c in s.chars() {
        if c == '"' || c == '\\' {
            // A range doubles them; an array escapes them.
            out.push(if range { c } else { '\\' });
        }
        out.push(c);
    }
    out.push('"');
    Some(())
}

fn write_array(out: &mut String, elem: Oid, raw: &[u8]) -> Option<()> {
    let mut r = Reader::new(raw);
    let ndim = usize::try_from(r.i32()?).ok()?;
    let _flags = r.i32()?;
    let _elem = r.u32()?;
    if ndim == 0 {
        out.push_str("{}");
        return Some(());
    }
    if ndim > 6 {
        return None;
    }
    let mut dims = [(0usize, 1i32); 6];
    for d in dims.iter_mut().take(ndim) {
        *d = (usize::try_from(r.i32()?).ok()?, r.i32()?);
    }
    let dims = dims.get(..ndim)?;
    if dims.iter().any(|&(_, lb)| lb != 1) {
        for &(n, lb) in dims {
            let _ = write!(out, "[{lb}:{}]", i64::from(lb) + n as i64 - 1);
        }
        out.push('=');
    }
    let delim = if elem == oid::BOX { ';' } else { ',' };
    write_dim(out, elem, dims, &mut r, delim)?;
    r.is_empty().then_some(())
}

fn write_dim(out: &mut String, elem: Oid, dims: &[(usize, i32)], r: &mut Reader<'_>, delim: char) -> Option<()> {
    let (&(n, _), inner) = dims.split_first()?;
    out.push('{');
    for i in 0..n {
        if i > 0 {
            out.push(delim);
        }
        if inner.is_empty() {
            let len = r.i32()?;
            if len < 0 {
                out.push_str("NULL");
            } else {
                write_quoted(out, elem, r.bytes(usize::try_from(len).ok()?)?, false)?;
            }
        } else {
            write_dim(out, elem, inner, r, delim)?;
        }
    }
    out.push('}');
    Some(())
}
