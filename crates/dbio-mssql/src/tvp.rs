//! Table-valued parameters: rows sent as one parameter of a table type.
//!
//! The rows are tuples (or anything [`Params`]), encoded as parameters are
//! and then reframed as the TVP's columns, in the buffers the statement
//! already writes into, so sending one allocates nothing once they have
//! grown to fit. Each column's type is its values': a string or a byte
//! string as `nvarchar(max)` or `varbinary(max)`, so that any length fits, a
//! decimal at the largest scale among the rows; the server converts them to
//! the table type's columns as it converts parameters.

use crate::error::{Error, Result};
use crate::proto::put_utf16;
use crate::proto::types as ty;
use crate::row::Params;
use crate::types::{Param, ToSql};

/// The most columns a table type has.
const MAX_COLUMNS: usize = 1024;
const TVP: u8 = 0xf3;
const TVP_ROW: u8 = 0x01;
const TVP_END: u8 = 0x00;

/// Rows sent as a table-valued parameter of the table type `type_name`
/// (`dbo.Lines`, or `Lines` in the default schema), declared `READONLY`.
///
/// ```no_run
/// # fn f(c: &mut dbio_mssql::Conn) -> dbio_mssql::Result<()> {
/// use dbio_mssql::TableValue;
/// let lines = [(1, "first"), (2, "second")];
/// c.execute("INSERT INTO lines SELECT * FROM @p1", &(TableValue::new("dbo.LineType", &lines),))?;
/// # Ok(()) }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct TableValue<'a, R> {
    type_name: &'a str,
    rows: &'a [R],
}

impl<'a, R: Params> TableValue<'a, R> {
    /// The rows `rows`, of the table type `type_name`.
    pub fn new(type_name: &'a str, rows: &'a [R]) -> Self {
        TableValue { type_name, rows }
    }
}

/// How a value's length is written.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
enum Form {
    /// One byte, 0 for NULL.
    #[default]
    Byte,
    /// Two bytes, 0xffff for NULL.
    Short,
    /// PLP: an eight-byte total, then chunks.
    Plp,
}

/// A column's type, settled from its values.
#[derive(Clone, Copy, Debug, Default)]
struct Col {
    /// Its TYPE_INFO; `len` bytes of it.
    info: [u8; 8],
    len: u8,
    form: Form,
    /// Whether a value other than NULL has given the type.
    known: bool,
}

/// One parameter, read: its TYPE_INFO, form, value with its length prefix,
/// and whether the value is NULL.
struct Raw<'b> {
    info: &'b [u8],
    form: Form,
    value: &'b [u8],
    null: bool,
}

fn cut() -> Error {
    Error::Protocol("a parameter cut short")
}

/// Reads the parameter at the start of `b`, returning it and its length.
fn read(b: &[u8]) -> Result<(Raw<'_>, usize)> {
    let p = b.get(2..).ok_or_else(cut)?;
    let &t = p.first().ok_or_else(cut)?;
    let (n, mut form) = match t {
        ty::INTN | ty::BITN | ty::FLTN | ty::GUID | ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => (2, Form::Byte),
        ty::DECIMALN | ty::NUMERICN => (4, Form::Byte),
        ty::DATEN => (1, Form::Byte),
        ty::BIGVARBINARY => (3, Form::Short),
        ty::NVARCHAR => (8, Form::Short),
        TVP => return Err(Error::conversion(t, "TableValue", "a table-valued parameter inside another")),
        _ => return Err(Error::conversion(t, "value", "a type a table-valued parameter does not send")),
    };
    let info = p.get(..n).ok_or_else(cut)?;
    if form == Form::Short && info.get(1..3) == Some(&[0xff, 0xff]) {
        form = Form::Plp;
    }
    let v = p.get(n..).ok_or_else(cut)?;
    let (len, null) = match form {
        Form::Byte => {
            let k = *v.first().ok_or_else(cut)? as usize;
            (1 + k, k == 0)
        }
        Form::Short => match u16::from_le_bytes(*v.first_chunk::<2>().ok_or_else(cut)?) {
            0xffff => (2, true),
            k => (2 + k as usize, false),
        },
        Form::Plp => {
            if u64::from_le_bytes(*v.first_chunk::<8>().ok_or_else(cut)?) == u64::MAX {
                (8, true)
            } else {
                let mut at = 8;
                loop {
                    let k = u32::from_le_bytes(*v.get(at..).and_then(|c| c.first_chunk::<4>()).ok_or_else(cut)?);
                    at += 4;
                    if k == 0 {
                        break;
                    }
                    at = at.checked_add(k as usize).ok_or_else(cut)?;
                }
                (at, false)
            }
        }
    };
    let value = v.get(..len).ok_or_else(cut)?;
    Ok((Raw { info, form, value, null }, 2 + n + len))
}

/// Settles column `c`'s type from a value: a string or bytes as `(max)`,
/// a decimal at the largest scale seen.
fn settle(c: &mut Col, r: &Raw<'_>) -> Result<()> {
    if r.null && c.known {
        return Ok(());
    }
    let mut info = [0u8; 8];
    let n = r.info.len().min(8);
    if let (Some(d), Some(s)) = (info.get_mut(..n), r.info.get(..n)) {
        d.copy_from_slice(s);
    }
    let mut form = r.form;
    match info {
        [ty::NVARCHAR | ty::BIGVARBINARY, ..] => {
            info[1] = 0xff;
            info[2] = 0xff;
            form = Form::Plp;
        }
        [ty::DECIMALN | ty::NUMERICN, ..] => {
            info[1] = 17;
            info[2] = 38;
            if c.known && c.info[0] == info[0] {
                info[3] = info[3].max(c.info[3]);
            }
        }
        _ => {}
    }
    if c.known && !r.null && c.info[0] != info[0] {
        return Err(Error::conversion(info[0], "value", "another type than the column's other rows"));
    }
    if !(c.known && r.null) {
        *c = Col { info, len: n as u8, form, known: !r.null };
    }
    Ok(())
}

/// Writes a value as its column takes it.
fn put(c: &Col, r: &Raw<'_>, out: &mut Vec<u8>) -> Result<()> {
    if r.null {
        match c.form {
            Form::Byte => out.push(0),
            Form::Short => out.extend_from_slice(&[0xff, 0xff]),
            Form::Plp => out.extend_from_slice(&u64::MAX.to_le_bytes()),
        }
        return Ok(());
    }
    if r.info.first() != c.info.first() {
        return Err(Error::conversion(
            r.info.first().copied().unwrap_or(0),
            "value",
            "another type than the column's other rows",
        ));
    }
    match (c.info, r.form) {
        ([ty::DECIMALN | ty::NUMERICN, _, _, to, ..], _) => {
            let scale = r.info.get(3).copied().unwrap_or(0);
            let Some((&sign, m)) = r.value.get(1..).and_then(<[u8]>::split_first) else { return Err(cut()) };
            let m = m.iter().rev().fold(0u128, |a, &x| a << 8 | u128::from(x));
            let m = 10u128
                .checked_pow(u32::from(to.saturating_sub(scale)))
                .and_then(|f| m.checked_mul(f))
                .filter(|&m| m < 10u128.pow(38))
                .ok_or_else(|| Error::conversion(ty::DECIMALN, "Decimal", "more than 38 digits"))?;
            out.extend_from_slice(&[17, sign]);
            out.extend_from_slice(&m.to_le_bytes());
        }
        (_, Form::Short) if c.form == Form::Plp => {
            let data = r.value.get(2..).unwrap_or_default();
            out.extend_from_slice(&(data.len() as u64).to_le_bytes());
            if !data.is_empty() {
                out.extend_from_slice(&(data.len() as u32).to_le_bytes());
                out.extend_from_slice(data);
            }
            out.extend_from_slice(&0u32.to_le_bytes());
        }
        _ => {
            if r.info != c.info.get(..usize::from(c.len)).unwrap_or_default() {
                let t = r.info.first().copied().unwrap_or(0);
                return Err(Error::conversion(t, "value", "another type than the column's other rows"));
            }
            out.extend_from_slice(r.value);
        }
    }
    Ok(())
}

/// A name without the brackets that quote it.
fn bare(s: &str) -> &str {
    s.strip_prefix('[').and_then(|s| s.strip_suffix(']')).unwrap_or(s)
}

/// Writes a B_VARCHAR: a length in characters, then UTF-16.
fn b_varchar(out: &mut Vec<u8>, s: &str) -> Result<()> {
    let n = s.encode_utf16().count();
    let n = u8::try_from(n).map_err(|_| Error::Config("a table type's name longer than 255 characters"))?;
    out.push(n);
    put_utf16(out, s);
    Ok(())
}

impl<R: Params> ToSql for TableValue<'_, R> {
    fn to_sql(&self, p: &mut Param<'_>) -> Result<()> {
        p.decl.extend_from_slice(self.type_name.as_bytes());
        p.decl.extend_from_slice(b" READONLY");
        let out = &mut *p.out;
        if self.rows.is_empty() {
            // An empty table goes as the parameter's default: the status
            // byte, written just before, says so.
            if let Some(status) = out.last_mut() {
                *status |= 0x02;
            }
        }
        out.push(TVP);
        let (schema, name) = self.type_name.rsplit_once('.').unwrap_or(("", self.type_name));
        out.push(0); // the database: the current one
        b_varchar(out, bare(schema))?;
        b_varchar(out, bare(name))?;
        let Some(first) = self.rows.first() else {
            // No rows: the TVP's null token, which the server reads as empty.
            out.extend_from_slice(&[0xff, 0xff, TVP_END, TVP_END]);
            return Ok(());
        };
        let count = first.count();
        if count == 0 || count > MAX_COLUMNS {
            return Err(Error::Config("a table-valued parameter's rows have no column, or more than 1024"));
        }
        let mut cols = [Col::default(); MAX_COLUMNS];
        let cols = cols.get_mut(..count).unwrap_or_default();
        // Each row is encoded as parameters, its values behind the
        // declarations already written (and its declarations behind the
        // values, dropped), read back from there and written as the TVP's:
        // first to settle the columns' types, then to send the rows.
        let (dmark, omark) = (p.decl.len(), out.len());
        for row in self.rows {
            if row.count() != count {
                return Err(Error::Config("rows of a table-valued parameter with other numbers of values"));
            }
            row.encode(out, p.decl)?;
            out.truncate(omark);
            let mut vals = p.decl.get(dmark..).unwrap_or_default();
            let mut done = true;
            for c in cols.iter_mut() {
                let (r, n) = read(vals)?;
                settle(c, &r)?;
                done &= c.known && !matches!(c.info[0], ty::DECIMALN | ty::NUMERICN);
                vals = vals.get(n..).unwrap_or_default();
            }
            p.decl.truncate(dmark);
            if done {
                break;
            }
        }
        out.extend_from_slice(&(count as u16).to_le_bytes());
        for c in cols.iter() {
            // User type, flags (nullable), TYPE_INFO, and an empty name.
            out.extend_from_slice(&[0, 0, 0, 0, 1, 0]);
            out.extend_from_slice(c.info.get(..usize::from(c.len)).unwrap_or_default());
            out.push(0);
        }
        out.push(TVP_END);
        for row in self.rows {
            out.push(TVP_ROW);
            let omark = out.len();
            let r = row.encode(out, p.decl);
            out.truncate(omark);
            let r = r.and_then(|()| {
                let mut vals = p.decl.get(dmark..).unwrap_or_default();
                for c in cols.iter() {
                    let (r, n) = read(vals)?;
                    put(c, &r, out)?;
                    vals = vals.get(n..).unwrap_or_default();
                }
                Ok(())
            });
            p.decl.truncate(dmark);
            r?;
        }
        out.push(TVP_END);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broken_parameters_never_panic() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut b = Vec::new();
        let mut out = Vec::new();
        for _ in 0..20_000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            b.clear();
            b.extend_from_slice(&[0, 0]);
            let types = [ty::INTN, ty::NVARCHAR, ty::BIGVARBINARY, ty::DECIMALN, ty::DATEN, TVP, 0x99];
            b.push(types[(seed >> 8) as usize % types.len()]);
            for k in 0..(seed % 30) as usize {
                b.push((seed >> (k % 56)) as u8);
            }
            if let Ok((r, n)) = read(&b) {
                assert!(n <= b.len());
                let mut c = Col::default();
                if settle(&mut c, &r).is_ok() {
                    out.clear();
                    let _ = put(&c, &r, &mut out);
                }
            }
        }
    }

    #[test]
    fn decimals_take_the_largest_scale() {
        let mut decl = Vec::new();
        let mut out = vec![0, 0];
        let rows = [(crate::Decimal::new(15, 1),), (crate::Decimal::new(2125, 3),)];
        TableValue::new("dbo.T", &rows).to_sql(&mut Param { decl: &mut decl, out: &mut out }).unwrap();
        assert_eq!(decl, b"dbo.T READONLY");
        // The column: decimal(38,3).
        let meta = [0, 0, 0, 0, 1, 0, ty::DECIMALN, 17, 38, 3, 0];
        assert!(out.windows(meta.len()).any(|w| w == meta));
        // 1.5 at scale 3 is 1500.
        let mut v = vec![17, 1];
        v.extend_from_slice(&1500u128.to_le_bytes());
        assert!(out.windows(v.len()).any(|w| w == v.as_slice()));
    }
}
