//! Bulk copy: `INSERT BULK`, then the rows in one BULK_LOAD message.
//!
//! SQL Server takes a bulk load's values in its columns' own types, not
//! converted as an `INSERT`'s are, so the table's columns are read first
//! (`SELECT TOP 0`), and each value is written in its column's type: an
//! integer into any integer, decimal, `money`, `float` or `bit` column it
//! fits, a decimal rounded to the column's scale, a date and time at the
//! column's precision, text into the column's code page. The rows go out as
//! they are added, in whole packets, so a load of any size holds at most a
//! few packets in memory, and once warm a row allocates nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::proto::types as ty;
use crate::proto::*;
use crate::row::Params;
use crate::types::{TypeInfo, utf16_to_char};
use dbio_core::connect::Connect;

/// How much of the message is gathered before whole packets go out.
const FLUSH_AT: usize = 32 * 1024;
/// Days from 0001-01-01 to 1900-01-01, where `datetime` counts from.
const DAYS_TO_1900: i64 = 693_595;
const DAY_100NS: u64 = 864_000_000_000;
/// The total a `(max)` value starts with in a bulk load: the server refuses
/// a known one there.
const PLP_UNKNOWN: u64 = 0xffff_ffff_ffff_fffe;

/// What `INSERT BULK` is told besides the columns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BulkOptions {
    /// Takes a table lock for the load (`TABLOCK`), which is faster and lets
    /// a load into an empty heap be minimally logged.
    pub table_lock: bool,
    /// Checks the table's constraints (`CHECK_CONSTRAINTS`); off, they are
    /// marked not trusted.
    pub check_constraints: bool,
    /// Runs the table's insert triggers (`FIRE_TRIGGERS`).
    pub fire_triggers: bool,
    /// Keeps NULL in a column with a default (`KEEP_NULLS`) rather than
    /// putting the default there.
    pub keep_nulls: bool,
}

/// A bulk load's state, kept on the connection so its buffers are reused.
#[derive(Default)]
pub(crate) struct Bulk {
    table: String,
    /// The columns' names, one after another; `ends` says where each ends.
    names: String,
    ends: Vec<usize>,
    opts: BulkOptions,
    /// The table's columns, as `SELECT TOP 0` described them, with their flags.
    targets: Vec<(TypeInfo, u16)>,
    /// The collations' names of the `char` and `varchar` columns, one after
    /// another; `coll_at` says where each column's lies, empty for none.
    colls: String,
    coll_at: Vec<(usize, usize)>,
    /// A row's parameters, encoded as for a call: declarations and values.
    decl: Vec<u8>,
    vals: Vec<u8>,
    sql: String,
    /// Whether `INSERT BULK` has run and the message begun.
    started: bool,
    /// Whether a load is under way, from `bulk_begin` to its end.
    pub(crate) open: bool,
    /// Whether the load was dropped unfinished, to abandon before the
    /// connection's next request.
    pub(crate) dropped: bool,
}

/// A value as a parameter carried it, read back into what it means.
#[derive(Clone, Copy, Debug)]
enum Val<'a> {
    Null,
    Int(i64),
    Bit(bool),
    Float(f64),
    Dec {
        neg: bool,
        m: u128,
        scale: u8,
    },
    Guid(&'a [u8]),
    /// Days since 0001-01-01.
    Date(i64),
    /// Hundreds of nanoseconds since midnight.
    Time(u64),
    DateTime(i64, u64),
    /// UTC, and the offset in minutes.
    Offset(i64, u64, i16),
    Bytes(&'a [u8]),
    /// UTF-16, little-endian.
    Text(&'a [u8]),
}

fn cut() -> Error {
    Error::Protocol("a parameter cut short")
}

fn uint(b: &[u8]) -> u64 {
    b.iter().rev().fold(0, |v, &x| v << 8 | u64::from(x))
}

/// Reads the parameter at the start of `b` (name, status, TYPE_INFO,
/// value), returning it and the bytes after it.
fn read_param(b: &[u8]) -> Result<(Val<'_>, &[u8])> {
    let b = b.get(2..).ok_or_else(cut)?;
    let (&t, rest) = b.split_first().ok_or_else(cut)?;
    // The TYPE_INFO after the type code, as the driver's own parameters write it.
    let info = match t {
        ty::INTN | ty::BITN | ty::FLTN | ty::GUID | ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => 1,
        ty::DECIMALN | ty::NUMERICN => 3,
        ty::DATEN => 0,
        ty::BIGVARBINARY => 2,
        ty::NVARCHAR => 7,
        _ => return Err(Error::conversion(t, "value", "a type bulk copy does not send")),
    };
    let head = rest.get(..info).ok_or_else(cut)?;
    let rest = rest.get(info..).ok_or_else(cut)?;
    if matches!(t, ty::BIGVARBINARY | ty::NVARCHAR) {
        let (data, rest) = if head.first_chunk::<2>() == Some(&[0xff, 0xff]) {
            // PLP: the total, chunks, the terminator; the driver writes one chunk.
            let total = u64::from_le_bytes(*rest.first_chunk::<8>().ok_or_else(cut)?);
            if total == u64::MAX {
                return Ok((Val::Null, rest.get(8..).ok_or_else(cut)?));
            }
            let mut at = 8;
            let mut data: &[u8] = &[];
            loop {
                let n = u32::from_le_bytes(*rest.get(at..).and_then(|c| c.first_chunk::<4>()).ok_or_else(cut)?);
                at += 4;
                if n == 0 {
                    break;
                }
                data = rest.get(at..at + n as usize).ok_or_else(cut)?;
                at += n as usize;
            }
            (data, rest.get(at..).ok_or_else(cut)?)
        } else {
            let n = u16::from_le_bytes(*rest.first_chunk::<2>().ok_or_else(cut)?);
            if n == 0xffff {
                return Ok((Val::Null, rest.get(2..).ok_or_else(cut)?));
            }
            let data = rest.get(2..2 + n as usize).ok_or_else(cut)?;
            (data, rest.get(2 + n as usize..).ok_or_else(cut)?)
        };
        return Ok((if t == ty::NVARCHAR { Val::Text(data) } else { Val::Bytes(data) }, rest));
    }
    let (&n, rest) = rest.split_first().ok_or_else(cut)?;
    let v = rest.get(..n as usize).ok_or_else(cut)?;
    let rest = rest.get(n as usize..).ok_or_else(cut)?;
    if n == 0 {
        return Ok((Val::Null, rest));
    }
    let val = match (t, v) {
        (ty::INTN, &[x]) => Val::Int(i64::from(x)),
        (ty::INTN, &[a, b]) => Val::Int(i64::from(i16::from_le_bytes([a, b]))),
        (ty::INTN, &[a, b, c, d]) => Val::Int(i64::from(i32::from_le_bytes([a, b, c, d]))),
        (ty::INTN, v) => Val::Int(uint(v) as i64),
        (ty::BITN, v) => Val::Bit(v.iter().any(|&x| x != 0)),
        (ty::FLTN, &[a, b, c, d]) => Val::Float(f64::from(f32::from_le_bytes([a, b, c, d]))),
        (ty::FLTN, v) => Val::Float(f64::from_bits(uint(v))),
        (ty::DECIMALN | ty::NUMERICN, v) => {
            let (&sign, m) = v.split_first().ok_or_else(cut)?;
            let m = m.iter().rev().fold(0u128, |a, &x| a << 8 | u128::from(x));
            Val::Dec { neg: sign == 0, m, scale: head.get(2).copied().unwrap_or(0) }
        }
        (ty::GUID, v) => Val::Guid(v),
        (ty::DATEN, v) => Val::Date(uint(v) as i64),
        (ty::TIMEN, v) => Val::Time(uint(v)),
        (ty::DATETIME2N, v) => {
            let (t, d) = v.split_at_checked(5).ok_or_else(cut)?;
            Val::DateTime(uint(d) as i64, uint(t))
        }
        (ty::DATETIMEOFFSETN, v) => {
            let (t, rest) = v.split_at_checked(5).ok_or_else(cut)?;
            let (d, o) = rest.split_at_checked(3).ok_or_else(cut)?;
            Val::Offset(uint(d) as i64, uint(t), uint(o) as u16 as i16)
        }
        _ => return Err(cut()),
    };
    Ok((val, rest))
}

#[cold]
fn wrong(t: &TypeInfo, why: &'static str) -> Error {
    Error::conversion(t.type_code(), "value", why)
}

/// Writes TYPE_INFO for `t`, as COLMETADATA carries it.
fn put_type_info(t: &TypeInfo, out: &mut Vec<u8>) {
    out.push(t.ty);
    match t.ty {
        ty::GUID | ty::INTN | ty::BITN | ty::FLTN | ty::MONEYN | ty::DATETIMEN => out.push(t.size as u8),
        ty::DECIMALN | ty::NUMERICN | ty::DECIMAL | ty::NUMERIC => {
            out.extend_from_slice(&[t.size as u8, t.precision, t.scale])
        }
        ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => out.push(t.scale),
        ty::BIGVARBINARY | ty::BIGBINARY => out.extend_from_slice(&(t.size as u16).to_le_bytes()),
        ty::BIGVARCHAR | ty::BIGCHAR | ty::NVARCHAR | ty::NCHAR => {
            out.extend_from_slice(&(t.size as u16).to_le_bytes());
            out.extend_from_slice(&t.collation.0);
        }
        _ => {}
    }
}

/// Writes the type `t` as SQL declares it.
fn put_decl(t: &TypeInfo, sql: &mut String) -> Result<()> {
    use std::fmt::Write;
    let name = t.type_name();
    let max = t.size == 0xffff;
    let _ = match t.ty {
        ty::INT1 | ty::INT2 | ty::INT4 | ty::INT8 | ty::INTN | ty::BIT | ty::BITN => write!(sql, "{name}"),
        ty::FLT4 | ty::FLT8 | ty::FLTN | ty::MONEY | ty::MONEY4 | ty::MONEYN => write!(sql, "{name}"),
        ty::DATETIME | ty::DATETIM4 | ty::DATETIMEN | ty::DATEN | ty::GUID => write!(sql, "{name}"),
        ty::DECIMAL | ty::DECIMALN | ty::NUMERIC | ty::NUMERICN => write!(sql, "{name}({},{})", t.precision, t.scale),
        ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => write!(sql, "{name}({})", t.scale),
        _ if max && matches!(t.ty, ty::BIGVARBINARY | ty::BIGVARCHAR | ty::NVARCHAR) => write!(sql, "{name}(max)"),
        ty::BIGVARBINARY | ty::BIGBINARY | ty::BIGVARCHAR | ty::BIGCHAR => write!(sql, "{name}({})", t.size),
        ty::NVARCHAR | ty::NCHAR => write!(sql, "{name}({})", t.size / 2),
        _ => return Err(wrong(t, "a column type bulk copy does not write")),
    };
    Ok(())
}

/// Writes `name` as a quoted identifier.
fn put_name(sql: &mut String, name: &str) {
    sql.push('[');
    for ch in name.chars() {
        sql.push(ch);
        if ch == ']' {
            sql.push(']');
        }
    }
    sql.push(']');
}

/// `m / 10^d`, rounded half away from zero.
fn round_div(m: u128, d: u32) -> Option<u128> {
    let f = 10u128.checked_pow(d)?;
    Some(m / f + u128::from(f > 1 && m % f >= f / 2))
}

/// The mantissa of a decimal at scale `to`, rounded as SQL Server rounds.
fn rescale(m: u128, scale: u8, to: u8) -> Option<u128> {
    if to >= scale {
        10u128.checked_pow(u32::from(to - scale)).and_then(|f| m.checked_mul(f))
    } else {
        round_div(m, u32::from(scale - to))
    }
}

/// The value as an integer, if it is one or a decimal with nothing after
/// the point.
fn as_int(v: Val<'_>) -> Option<i64> {
    match v {
        Val::Int(i) => Some(i),
        Val::Bit(b) => Some(i64::from(b)),
        Val::Dec { neg, m, scale } => {
            let m = i64::try_from(rescale(m, scale, 0)?).ok()?;
            Some(if neg { -m } else { m })
        }
        _ => None,
    }
}

/// The value as a decimal mantissa at `scale`, and its sign.
fn as_dec(v: Val<'_>, scale: u8) -> Option<(bool, u128)> {
    match v {
        Val::Dec { neg, m, scale: s } => Some((neg, rescale(m, s, scale)?)),
        Val::Int(i) => Some((i < 0, rescale(u128::from(i.unsigned_abs()), 0, scale)?)),
        Val::Bit(b) => Some((false, rescale(u128::from(b), 0, scale)?)),
        Val::Float(f) => {
            let m = (f.abs() * 10f64.powi(i32::from(scale))).round();
            (m.is_finite() && m < 1e38).then_some((f < 0.0, m as u128))
        }
        _ => None,
    }
}

/// The time of day at `scale`, and whether it rounded up to midnight.
fn time_at(t100: u64, scale: u8) -> (u64, bool) {
    let d = 7u32.saturating_sub(u32::from(scale));
    let v = round_div(u128::from(t100), d).unwrap_or(0) as u64;
    let day = DAY_100NS / 10u64.pow(d);
    if v >= day { (v - day, true) } else { (v, false) }
}

fn time_len(scale: u8) -> usize {
    match scale {
        0..=2 => 3,
        3 | 4 => 4,
        _ => 5,
    }
}

fn put_le(out: &mut Vec<u8>, v: u64, n: usize) {
    out.extend_from_slice(v.to_le_bytes().get(..n).unwrap_or_default());
}

/// Writes a variable-length value of `n` bytes, as `(max)` takes it or with
/// a two-byte length, refusing one longer than the column.
fn put_var(t: &TypeInfo, out: &mut Vec<u8>, n: usize, body: impl FnOnce(&mut Vec<u8>)) -> Result<()> {
    if t.plp {
        let chunk = u32::try_from(n).map_err(|_| wrong(t, "longer than 4 GiB"))?;
        out.extend_from_slice(&PLP_UNKNOWN.to_le_bytes());
        if n > 0 {
            out.extend_from_slice(&chunk.to_le_bytes());
            body(out);
        }
        out.extend_from_slice(&0u32.to_le_bytes());
    } else {
        if n > t.size as usize {
            return Err(wrong(t, "longer than the column"));
        }
        out.extend_from_slice(&(n as u16).to_le_bytes());
        body(out);
    }
    Ok(())
}

/// Writes `v` in the type of column `t`, with the length prefix its type
/// takes: the work of the load.
fn put_bulk_value(t: &TypeInfo, nullable: bool, v: Val<'_>, out: &mut Vec<u8>) -> Result<()> {
    let fixed = matches!(
        t.ty,
        ty::INT1
            | ty::INT2
            | ty::INT4
            | ty::INT8
            | ty::BIT
            | ty::FLT4
            | ty::FLT8
            | ty::MONEY
            | ty::MONEY4
            | ty::DATETIME
            | ty::DATETIM4
    );
    let var =
        matches!(t.ty, ty::BIGVARBINARY | ty::BIGBINARY | ty::BIGVARCHAR | ty::BIGCHAR | ty::NVARCHAR | ty::NCHAR);
    if let Val::Null = v {
        if fixed || !nullable {
            return Err(wrong(t, "NULL into a column that does not take it"));
        }
        if var && t.plp {
            out.extend_from_slice(&u64::MAX.to_le_bytes());
        } else if var {
            out.extend_from_slice(&[0xff, 0xff]);
        } else {
            out.push(0);
        }
        return Ok(());
    }
    let incompatible = || wrong(t, "a value the column's type does not take");
    let range = || wrong(t, "out of the column's range");
    // The one-byte length before a value, unless the column's type is fixed.
    let sized = |out: &mut Vec<u8>, n: usize| {
        if !fixed {
            out.push(n as u8);
        }
    };
    match t.ty {
        ty::INT1 | ty::INT2 | ty::INT4 | ty::INT8 | ty::INTN => {
            let i = as_int(v).ok_or_else(incompatible)?;
            let n = t.size as usize;
            let ok = match n {
                1 => (0..=255).contains(&i),
                2 => i16::try_from(i).is_ok(),
                4 => i32::try_from(i).is_ok(),
                _ => true,
            };
            if !ok {
                return Err(range());
            }
            sized(out, n);
            put_le(out, i as u64, n);
        }
        ty::BIT | ty::BITN => {
            let b = match v {
                Val::Bit(b) => b,
                v => as_int(v).ok_or_else(incompatible)? != 0,
            };
            sized(out, 1);
            out.push(u8::from(b));
        }
        ty::FLT4 | ty::FLT8 | ty::FLTN => {
            let f = match v {
                Val::Float(f) => f,
                Val::Dec { neg, m, scale } => {
                    let f = m as f64 / 10f64.powi(i32::from(scale));
                    if neg { -f } else { f }
                }
                v => as_int(v).ok_or_else(incompatible)? as f64,
            };
            if t.size == 4 {
                sized(out, 4);
                out.extend_from_slice(&(f as f32).to_le_bytes());
            } else {
                sized(out, 8);
                out.extend_from_slice(&f.to_le_bytes());
            }
        }
        ty::MONEY | ty::MONEY4 | ty::MONEYN => {
            let (neg, m) = as_dec(v, 4).ok_or_else(incompatible)?;
            let m = i64::try_from(m).map_err(|_| range())?;
            let m = if neg { -m } else { m };
            if t.size == 4 {
                let m = i32::try_from(m).map_err(|_| range())?;
                sized(out, 4);
                out.extend_from_slice(&m.to_le_bytes());
            } else {
                sized(out, 8);
                out.extend_from_slice(&((m >> 32) as i32).to_le_bytes());
                out.extend_from_slice(&(m as u32).to_le_bytes());
            }
        }
        ty::DECIMAL | ty::DECIMALN | ty::NUMERIC | ty::NUMERICN => {
            let (neg, m) = as_dec(v, t.scale).ok_or_else(incompatible)?;
            if m >= 10u128.checked_pow(u32::from(t.precision)).unwrap_or(u128::MAX) {
                return Err(range());
            }
            let n = (t.size as usize).clamp(5, 17);
            out.push(n as u8);
            out.push(u8::from(!neg || m == 0));
            out.extend_from_slice(m.to_le_bytes().get(..n - 1).unwrap_or_default());
        }
        ty::GUID => match v {
            Val::Guid(g) if g.len() == 16 => {
                out.push(16);
                out.extend_from_slice(g);
            }
            _ => return Err(incompatible()),
        },
        ty::DATEN => {
            let d = match v {
                Val::Date(d) | Val::DateTime(d, _) => d,
                _ => return Err(incompatible()),
            };
            out.push(3);
            put_le(out, d as u64, 3);
        }
        ty::TIMEN => {
            let t100 = match v {
                Val::Time(t) | Val::DateTime(_, t) => t,
                _ => return Err(incompatible()),
            };
            // A time rounded up to midnight is midnight, as SQL Server has it.
            let (v, _) = time_at(t100, t.scale);
            let n = time_len(t.scale);
            out.push(n as u8);
            put_le(out, v, n);
        }
        ty::DATETIME2N | ty::DATETIMEOFFSETN => {
            let (d, t100, offset) = match (v, t.ty) {
                (Val::DateTime(d, t), _) => (d, t, 0),
                (Val::Date(d), _) => (d, 0, 0),
                (Val::Offset(d, t, o), ty::DATETIMEOFFSETN) => (d, t, o),
                _ => return Err(incompatible()),
            };
            let (v, next) = time_at(t100, t.scale);
            let d = d + i64::from(next);
            if !(0..3_652_059).contains(&d) {
                return Err(range());
            }
            let n = time_len(t.scale);
            let off = if t.ty == ty::DATETIMEOFFSETN { 2 } else { 0 };
            out.push((n + 3 + off) as u8);
            put_le(out, v, n);
            put_le(out, d as u64, 3);
            if off != 0 {
                out.extend_from_slice(&offset.to_le_bytes());
            }
        }
        ty::DATETIME | ty::DATETIM4 | ty::DATETIMEN => {
            let (d, t100) = match v {
                Val::DateTime(d, t) => (d, t),
                Val::Date(d) => (d, 0),
                _ => return Err(incompatible()),
            };
            let mut days = d - DAYS_TO_1900;
            if t.size == 4 {
                let mut minutes = t100 / 600_000_000;
                if t100 % 600_000_000 >= 299_980_000 {
                    minutes += 1;
                }
                if minutes == 1440 {
                    minutes = 0;
                    days += 1;
                }
                let days = u16::try_from(days).map_err(|_| range())?;
                sized(out, 4);
                out.extend_from_slice(&days.to_le_bytes());
                out.extend_from_slice(&(minutes as u16).to_le_bytes());
            } else {
                // 300 ticks a second.
                let mut ticks = round_div(u128::from(t100) * 3, 5).unwrap_or(0) as u32;
                if ticks >= 25_920_000 {
                    ticks = 0;
                    days += 1;
                }
                if !(-53_690..=2_958_463).contains(&days) {
                    return Err(range());
                }
                sized(out, 8);
                out.extend_from_slice(&(days as i32).to_le_bytes());
                out.extend_from_slice(&ticks.to_le_bytes());
            }
        }
        ty::BIGVARBINARY | ty::BIGBINARY => {
            let Val::Bytes(b) = v else { return Err(incompatible()) };
            let pad = if t.ty == ty::BIGBINARY { (t.size as usize).saturating_sub(b.len()) } else { 0 };
            put_var(t, out, b.len() + pad, |out| {
                out.extend_from_slice(b);
                out.resize(out.len() + pad, 0);
            })?;
        }
        ty::NVARCHAR | ty::NCHAR => {
            let Val::Text(s) = v else { return Err(incompatible()) };
            let pad = if t.ty == ty::NCHAR { (t.size as usize).saturating_sub(s.len()) } else { 0 };
            put_var(t, out, s.len() + pad, |out| {
                out.extend_from_slice(s);
                for _ in 0..pad / 2 {
                    out.extend_from_slice(&[b' ', 0]);
                }
            })?;
        }
        ty::BIGVARCHAR | ty::BIGCHAR => {
            let Val::Text(s) = v else { return Err(incompatible()) };
            // Converted behind room for its length, filled in once known.
            let at = out.len();
            let head = if t.plp { 12 } else { 2 };
            out.resize(at + head, 0);
            if utf16_to_char(s, t.collation, out).is_err() {
                out.truncate(at);
                return Err(wrong(t, "a code page the driver does not write"));
            }
            let mut n = out.len() - at - head;
            if t.ty == ty::BIGCHAR {
                let pad = (t.size as usize).saturating_sub(n);
                out.resize(out.len() + pad, b' ');
                n += pad;
            }
            if !t.plp && n > t.size as usize {
                out.truncate(at);
                return Err(wrong(t, "longer than the column"));
            }
            let mut len = [0u8; 12];
            let (total, chunk) = len.split_at_mut(8);
            if t.plp {
                total.copy_from_slice(&PLP_UNKNOWN.to_le_bytes());
                chunk.copy_from_slice(&(n as u32).to_le_bytes());
            } else if let Some(h) = len.get_mut(..2) {
                h.copy_from_slice(&(n as u16).to_le_bytes());
            }
            if let (Some(h), Some(l)) = (out.get_mut(at..at + head), len.get(..head)) {
                h.copy_from_slice(l);
            }
            if t.plp {
                if n == 0 {
                    // No chunk, only the terminator, after the total.
                    out.truncate(at + 8);
                }
                out.extend_from_slice(&0u32.to_le_bytes());
            }
        }
        _ => return Err(wrong(t, "a column type bulk copy does not write")),
    }
    Ok(())
}

impl<S: Connect> Core<S> {
    /// Starts a load into `table` of the columns named: nothing is sent
    /// until the first row.
    pub(crate) async fn bulk_begin(&mut self, table: &str, columns: &[&str], opts: BulkOptions) -> Result<()> {
        self.ready().await?;
        if columns.is_empty() {
            return Err(Error::Config("a bulk load names no column"));
        }
        let b = &mut self.bulk;
        b.table.clear();
        b.table.push_str(table);
        b.names.clear();
        b.ends.clear();
        for c in columns {
            b.names.push_str(c);
            b.ends.push(b.names.len());
        }
        b.opts = opts;
        b.started = false;
        b.open = true;
        b.dropped = false;
        Ok(())
    }

    /// Adds a row: its values in the order the columns were named.
    pub(crate) async fn bulk_row<P: Params + ?Sized>(&mut self, row: &P) -> Result<()> {
        if !self.bulk.open {
            return Err(Error::Closed);
        }
        if row.count() != self.bulk.ends.len() {
            return Err(Error::Config("a row with another number of values than the columns named"));
        }
        if !self.bulk.started {
            self.bulk_start().await?;
        }
        let Core { io, bulk, .. } = self;
        bulk.decl.clear();
        bulk.vals.clear();
        row.encode(&mut bulk.decl, &mut bulk.vals)?;
        let mark = io.wbuf.len();
        io.wbuf.push(TOK_ROW);
        let mut vals = bulk.vals.as_slice();
        for (t, flags) in &bulk.targets {
            let r = read_param(vals).and_then(|(v, rest)| {
                vals = rest;
                put_bulk_value(t, flags & 1 != 0, v, &mut io.wbuf)
            });
            if let Err(e) = r {
                io.wbuf.truncate(mark);
                return Err(e);
            }
        }
        if self.io.wbuf.len() >= FLUSH_AT {
            if let Err(e) = self.io.send_part(PKT_BULK_LOAD, false, false).await {
                self.bulk.open = false;
                return Err(self.fatal(e));
            }
        }
        Ok(())
    }

    /// Reads the table's columns, runs `INSERT BULK` and begins the message
    /// with its COLMETADATA.
    async fn bulk_start(&mut self) -> Result<()> {
        let r = self.bulk_start_inner().await;
        if r.is_err() {
            self.bulk.open = false;
        }
        r
    }

    async fn bulk_start_inner(&mut self) -> Result<()> {
        let mut sql = std::mem::take(&mut self.bulk.sql);
        sql.clear();
        sql.push_str("SELECT TOP 0 ");
        self.bulk_columns(&mut sql);
        sql.push_str(" FROM ");
        sql.push_str(&self.bulk.table);
        let mut r = self.bulk_targets(&sql).await;
        let chars = self.bulk.targets.iter().any(|(t, _)| matches!(t.ty, ty::BIGVARCHAR | ty::BIGCHAR));
        self.bulk.colls.clear();
        self.bulk.coll_at.clear();
        if r.is_ok() && chars {
            sql.clear();
            let table = self.bulk.table.as_str();
            // A temporary table's columns are in tempdb's catalog.
            sql.push_str(if table.starts_with('#') || table.starts_with("[#") { "EXEC tempdb.." } else { "EXEC " });
            sql.push_str("sp_tablecollations_100 N'");
            for ch in table.chars() {
                sql.push(ch);
                if ch == '\'' {
                    sql.push('\'');
                }
            }
            sql.push('\'');
            r = self.bulk_collations(&sql).await;
        }
        let b = &mut self.bulk;
        if let Err(e) = r {
            b.sql = sql;
            return Err(e);
        }
        sql.clear();
        sql.push_str("INSERT BULK ");
        sql.push_str(&b.table);
        sql.push_str(" (");
        let mut start = 0;
        for (i, (&end, (t, _))) in b.ends.iter().zip(&b.targets).enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            put_name(&mut sql, b.names.get(start..end).unwrap_or_default());
            start = end;
            sql.push(' ');
            if let Err(e) = put_decl(t, &mut sql) {
                b.sql = sql;
                return Err(e);
            }
            // Without it the server reads the bytes in the database's code page.
            if let Some(coll) = b.coll_at.get(i).and_then(|&(s, e)| b.colls.get(s..e)).filter(|c| !c.is_empty()) {
                sql.push_str(" COLLATE ");
                sql.push_str(coll);
            }
        }
        sql.push(')');
        let o = b.opts;
        let hints = [
            (o.table_lock, "TABLOCK"),
            (o.check_constraints, "CHECK_CONSTRAINTS"),
            (o.fire_triggers, "FIRE_TRIGGERS"),
            (o.keep_nulls, "KEEP_NULLS"),
        ];
        let mut first = true;
        for (on, h) in hints {
            if on {
                sql.push_str(if first { " WITH (" } else { ", " });
                sql.push_str(h);
                first = false;
            }
        }
        if !first {
            sql.push(')');
        }
        let r = self.batch_sql(&sql).await;
        self.bulk.sql = sql;
        r?;
        // COLMETADATA: each column's user type, flags, TYPE_INFO and name.
        let Core { io, bulk, .. } = self;
        io.begin();
        let w = &mut io.wbuf;
        w.push(TOK_COLMETADATA);
        w.extend_from_slice(&(bulk.targets.len() as u16).to_le_bytes());
        let mut start = 0;
        for ((t, flags), &end) in bulk.targets.iter().zip(&bulk.ends) {
            w.extend_from_slice(&[0, 0, 0, 0]);
            w.extend_from_slice(&flags.to_le_bytes());
            put_type_info(t, w);
            let name = bulk.names.get(start..end).unwrap_or_default();
            start = end;
            w.push(name.encode_utf16().count().min(255) as u8);
            put_utf16(w, name);
        }
        bulk.started = true;
        Ok(())
    }

    /// The columns named, quoted, between commas.
    fn bulk_columns(&self, sql: &mut String) {
        let mut start = 0;
        for (i, &end) in self.bulk.ends.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            put_name(sql, self.bulk.names.get(start..end).unwrap_or_default());
            start = end;
        }
    }

    /// Reads the table's columns with `sql`, a `SELECT TOP 0`.
    async fn bulk_targets(&mut self, sql: &str) -> Result<()> {
        let mut rows = self.query(sql, &()).await?;
        rows.finish().await?;
        let mut targets = std::mem::take(&mut self.bulk.targets);
        targets.clear();
        targets.extend(self.columns().iter().map(|c| (c.info, c.flags)));
        let n = targets.len();
        self.bulk.targets = targets;
        if n != self.bulk.ends.len() {
            return Err(Error::Protocol("the table described another number of columns"));
        }
        Ok(())
    }

    /// Reads the collations of the table's columns with `sql`, a call of
    /// `sp_tablecollations_100`: name and collation, by the columns' names.
    async fn bulk_collations(&mut self, sql: &str) -> Result<()> {
        let mut bulk = std::mem::take(&mut self.bulk);
        bulk.coll_at.resize(bulk.ends.len(), (0, 0));
        let mut rows = self.query(sql, &()).await?;
        let r = async {
            while let Some(row) = rows.next().await? {
                let name: &str = row.get(1)?;
                let Some(coll) = row.get::<Option<&str>, _>(3)? else { continue };
                let mut start = 0;
                for (i, &end) in bulk.ends.iter().enumerate() {
                    let ours = bulk.names.get(start..end).unwrap_or_default();
                    start = end;
                    if ours.eq_ignore_ascii_case(name) {
                        let at = bulk.colls.len();
                        bulk.colls.push_str(coll);
                        if let Some(slot) = bulk.coll_at.get_mut(i) {
                            *slot = (at, bulk.colls.len());
                        }
                    }
                }
            }
            rows.finish().await.map(drop)
        }
        .await;
        self.bulk = bulk;
        r
    }

    /// Ends the load: the rows not yet sent and a DONE go out, and the
    /// server's count of rows copied comes back.
    pub(crate) async fn bulk_finish(&mut self) -> Result<u64> {
        if !std::mem::take(&mut self.bulk.open) {
            return Err(Error::Closed);
        }
        if !self.bulk.started {
            return Ok(0);
        }
        self.io.wbuf.push(TOK_DONE);
        self.io.wbuf.extend_from_slice(&[0; 12]);
        self.reset_reply();
        if let Err(e) = self.io.send_part(PKT_BULK_LOAD, true, false).await {
            return Err(self.fatal(e));
        }
        self.io.start_reply();
        self.drain().await?;
        self.reply_result()
    }

    /// Abandons the load: the server is told to drop the message, so no
    /// row of it is kept.
    pub(crate) async fn bulk_abort(&mut self) -> Result<()> {
        self.bulk.dropped = false;
        if !std::mem::take(&mut self.bulk.open) || !self.bulk.started {
            return Ok(());
        }
        self.io.wbuf.truncate(HEADER);
        self.reset_reply();
        if let Err(e) = self.io.send_part(PKT_BULK_LOAD, true, true).await {
            return Err(self.fatal(e));
        }
        self.io.start_reply();
        self.drain().await.map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(t: u8, size: u32, precision: u8, scale: u8) -> TypeInfo {
        let mut i = TypeInfo { ty: t, size, precision, scale, plp: size == 0xffff, ..Default::default() };
        i.set_kind();
        i
    }

    #[test]
    fn broken_parameters_never_panic() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut buf = Vec::new();
        for _ in 0..20_000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let n = (seed % 40) as usize;
            buf.clear();
            buf.extend_from_slice(&[0, 0]);
            let types = [ty::INTN, ty::NVARCHAR, ty::BIGVARBINARY, ty::DECIMALN, ty::DATETIMEOFFSETN, ty::DATEN, 0x99];
            buf.push(types[(seed >> 8) as usize % types.len()]);
            for k in 0..n {
                buf.push((seed >> (k % 56)) as u8);
            }
            if let Ok((v, _)) = read_param(&buf) {
                let mut out = Vec::new();
                for t in [
                    info(ty::INTN, 4, 0, 0),
                    info(ty::DECIMALN, 9, 12, 3),
                    info(ty::DATETIMEN, 4, 0, 0),
                    info(ty::DATETIME, 8, 0, 0),
                    info(ty::TIMEN, 0, 0, 0),
                    info(ty::NCHAR, 6, 0, 0),
                    info(ty::BIGVARCHAR, 0xffff, 0, 0),
                    info(ty::MONEY4, 4, 0, 0),
                ] {
                    let _ = put_bulk_value(&t, true, v, &mut out);
                }
            }
        }
    }

    #[test]
    fn values_in_the_columns_types() {
        let mut out = Vec::new();
        let dec = |m: u128, scale: u8| Val::Dec { neg: false, m, scale };
        // Rounded half away from zero to the column's scale.
        put_bulk_value(&info(ty::DECIMALN, 5, 5, 2), true, dec(12_345, 3), &mut out).unwrap();
        assert_eq!(out, [5, 1, 0xd3, 0x04, 0, 0]);
        out.clear();
        assert!(put_bulk_value(&info(ty::DECIMALN, 5, 3, 0), true, Val::Int(1000), &mut out).is_err());
        // Money: the value times 10 000, high half first.
        put_bulk_value(&info(ty::MONEY, 8, 0, 0), false, Val::Int(-1), &mut out).unwrap();
        assert_eq!(
            out,
            (-10_000i64 >> 32).to_le_bytes()[..4]
                .iter()
                .chain(&((-10_000i64) as u32).to_le_bytes())
                .copied()
                .collect::<Vec<_>>()
        );
        out.clear();
        // tinyint is unsigned; a fixed type has no length byte and no NULL.
        assert!(put_bulk_value(&info(ty::INT1, 1, 0, 0), false, Val::Int(-1), &mut out).is_err());
        assert!(put_bulk_value(&info(ty::INT4, 4, 0, 0), false, Val::Null, &mut out).is_err());
        put_bulk_value(&info(ty::INT4, 4, 0, 0), false, Val::Int(7), &mut out).unwrap();
        assert_eq!(out, [7, 0, 0, 0]);
        out.clear();
        // 23:59:59.9999999 is the next day's midnight in a datetime.
        put_bulk_value(&info(ty::DATETIMEN, 8, 0, 0), true, Val::DateTime(DAYS_TO_1900, DAY_100NS - 1), &mut out)
            .unwrap();
        assert_eq!(out, [8, 1, 0, 0, 0, 0, 0, 0, 0]);
        out.clear();
        // A (max) value: unknown length, one chunk, the terminator.
        put_bulk_value(&info(ty::NVARCHAR, 0xffff, 0, 0), true, Val::Text(&[b'a', 0]), &mut out).unwrap();
        assert_eq!(out, [0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2, 0, 0, 0, b'a', 0, 0, 0, 0, 0]);
    }
}
