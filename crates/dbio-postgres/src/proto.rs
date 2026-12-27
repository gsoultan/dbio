//! Frontend messages, written straight into the connection's write buffer.

use crate::types::Oid;
use dbio_core::buf::BufMut;

/// Execute of the unnamed portal with no row limit, then Sync: the tail of
/// every extended-protocol statement, as constant bytes.
pub(crate) const EXECUTE_SYNC: &[u8] = b"E\0\0\0\x09\0\0\0\0\0S\0\0\0\x04";
pub(crate) const EXECUTE: &[u8] = b"E\0\0\0\x09\0\0\0\0\0";
/// Describe of the unnamed portal: the rows a bound statement will return.
pub(crate) const DESCRIBE_PORTAL: &[u8] = b"D\0\0\0\x06P\0";
pub(crate) const SYNC: &[u8] = b"S\0\0\0\x04";
pub(crate) const FLUSH: &[u8] = b"H\0\0\0\x04";
pub(crate) const TERMINATE: &[u8] = b"X\0\0\0\x04";
pub(crate) const COPY_DONE: &[u8] = b"c\0\0\0\x04";
/// Bind of the unnamed statement to the unnamed portal with no parameters
/// and text results.
pub(crate) const BIND_UNNAMED_EMPTY: &[u8] = b"B\0\0\0\x0c\0\0\0\0\0\0\0\0";

pub(crate) fn parse(w: &mut Vec<u8>, name: &str, sql: &str, types: &[Oid]) {
    w.put_u8(b'P');
    let at = w.reserve_len();
    w.put_cstr(name.as_bytes());
    w.put_cstr(sql.as_bytes());
    w.put_i16(types.len() as i16);
    for &t in types {
        w.put_i32(t as i32);
    }
    w.patch_len(at);
}

pub(crate) fn describe_statement(w: &mut Vec<u8>, name: &str) {
    w.put_u8(b'D');
    let at = w.reserve_len();
    w.put_u8(b'S');
    w.put_cstr(name.as_bytes());
    w.patch_len(at);
}

pub(crate) fn close_statement(w: &mut Vec<u8>, name: &str) {
    w.put_u8(b'C');
    let at = w.reserve_len();
    w.put_u8(b'S');
    w.put_cstr(name.as_bytes());
    w.patch_len(at);
}

pub(crate) fn query(w: &mut Vec<u8>, parts: &[&str]) {
    w.put_u8(b'Q');
    let at = w.reserve_len();
    for p in parts {
        w.extend_from_slice(p.as_bytes());
    }
    w.put_u8(0);
    w.patch_len(at);
}

/// A simple Query of `BEGIN ...;` followed by `parts`, so that a refused
/// `BEGIN` aborts the rest of the string.
pub(crate) fn query_after_begin(w: &mut Vec<u8>, opts: &crate::tx::TxOptions, parts: &[&str]) {
    w.put_u8(b'Q');
    let at = w.reserve_len();
    opts.write_begin(w);
    w.put_u8(b';');
    for p in parts {
        w.extend_from_slice(p.as_bytes());
    }
    w.put_u8(0);
    w.patch_len(at);
}

pub(crate) fn startup(w: &mut Vec<u8>, minor: u16, params: &[(&str, &str)]) {
    let at = w.reserve_len();
    w.put_i32(196_608 + i32::from(minor)); // protocol 3.minor
    for (k, v) in params {
        w.put_cstr(k.as_bytes());
        w.put_cstr(v.as_bytes());
    }
    w.put_u8(0);
    w.patch_len(at);
}

pub(crate) fn password(w: &mut Vec<u8>, data: &[u8], nul: bool) {
    w.put_u8(b'p');
    let at = w.reserve_len();
    w.extend_from_slice(data);
    if nul {
        w.put_u8(0);
    }
    w.patch_len(at);
}

pub(crate) fn sasl_initial(w: &mut Vec<u8>, mechanism: &str, data: &[u8]) {
    w.put_u8(b'p');
    let at = w.reserve_len();
    w.put_cstr(mechanism.as_bytes());
    w.put_i32(data.len() as i32);
    w.extend_from_slice(data);
    w.patch_len(at);
}

/// A CommandComplete tag's row count: the last word, if it is a number.
pub(crate) fn rows_affected(tag: &[u8]) -> u64 {
    let tag = tag.strip_suffix(&[0]).unwrap_or(tag);
    let last = tag.rsplit(|&b| b == b' ').next().unwrap_or(&[]);
    let mut n: u64 = 0;
    if last.is_empty() {
        return 0;
    }
    for &b in last {
        if !b.is_ascii_digit() {
            return 0;
        }
        n = n.saturating_mul(10).saturating_add((b - b'0') as u64);
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tags() {
        assert_eq!(rows_affected(b"INSERT 0 5\0"), 5);
        assert_eq!(rows_affected(b"SELECT 100\0"), 100);
        assert_eq!(rows_affected(b"BEGIN\0"), 0);
        assert_eq!(rows_affected(b"CREATE TABLE\0"), 0);
    }
    #[test]
    fn constants_are_well_formed() {
        let mut w = Vec::new();
        w.put_u8(b'E');
        let at = w.reserve_len();
        w.put_cstr(b"");
        w.put_i32(0);
        w.patch_len(at);
        assert_eq!(w, EXECUTE);
        let mut b = Vec::new();
        b.put_u8(b'B');
        let at = b.reserve_len();
        b.put_cstr(b"");
        b.put_cstr(b"");
        b.put_i16(0);
        b.put_i16(0);
        b.put_i16(0);
        b.patch_len(at);
        assert_eq!(b, BIND_UNNAMED_EMPTY);
    }
}
