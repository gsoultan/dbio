//! The native protocol, versions 4 and 5: opcodes, flags, the notations a body is
//! written in, and the parsing of errors.

use crate::error::{DbError, Error};
use dbio_core::buf::Reader;

pub(crate) const HEADER: usize = 9;

pub(crate) const OP_ERROR: u8 = 0x00;
pub(crate) const OP_STARTUP: u8 = 0x01;
pub(crate) const OP_READY: u8 = 0x02;
pub(crate) const OP_AUTHENTICATE: u8 = 0x03;
pub(crate) const OP_OPTIONS: u8 = 0x05;
pub(crate) const OP_SUPPORTED: u8 = 0x06;
pub(crate) const OP_QUERY: u8 = 0x07;
pub(crate) const OP_RESULT: u8 = 0x08;
pub(crate) const OP_PREPARE: u8 = 0x09;
pub(crate) const OP_EXECUTE: u8 = 0x0a;
pub(crate) const OP_REGISTER: u8 = 0x0b;
pub(crate) const OP_EVENT: u8 = 0x0c;
pub(crate) const OP_BATCH: u8 = 0x0d;
pub(crate) const OP_AUTH_CHALLENGE: u8 = 0x0e;
pub(crate) const OP_AUTH_RESPONSE: u8 = 0x0f;
pub(crate) const OP_AUTH_SUCCESS: u8 = 0x10;

pub(crate) const FLAG_COMPRESSION: u8 = 0x01;
pub(crate) const FLAG_TRACING: u8 = 0x02;
pub(crate) const FLAG_CUSTOM_PAYLOAD: u8 = 0x04;
pub(crate) const FLAG_WARNING: u8 = 0x08;

/// Query parameter flags.
pub(crate) const Q_VALUES: u8 = 0x01;
pub(crate) const Q_SKIP_METADATA: u8 = 0x02;
pub(crate) const Q_PAGE_SIZE: u8 = 0x04;
pub(crate) const Q_PAGING_STATE: u8 = 0x08;
pub(crate) const Q_SERIAL: u8 = 0x10;

pub(crate) const RESULT_VOID: i32 = 0x0001;
pub(crate) const RESULT_ROWS: i32 = 0x0002;
pub(crate) const RESULT_SET_KEYSPACE: i32 = 0x0003;
pub(crate) const RESULT_PREPARED: i32 = 0x0004;
pub(crate) const RESULT_SCHEMA_CHANGE: i32 = 0x0005;

/// Rows metadata flags.
pub(crate) const META_GLOBAL: i32 = 0x0001;
pub(crate) const META_MORE_PAGES: i32 = 0x0002;
pub(crate) const META_NO_METADATA: i32 = 0x0004;
/// v5: the columns changed since the id the request carried.
pub(crate) const META_CHANGED: i32 = 0x0008;

pub(crate) const MALFORMED: Error = Error::Protocol("a malformed frame");

/// A consistency level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u16)]
#[allow(missing_docs)]
pub enum Consistency {
    Any = 0x0000,
    One = 0x0001,
    Two = 0x0002,
    Three = 0x0003,
    Quorum = 0x0004,
    All = 0x0005,
    LocalQuorum = 0x0006,
    EachQuorum = 0x0007,
    Serial = 0x0008,
    LocalSerial = 0x0009,
    LocalOne = 0x000a,
}

const NAMES: [&str; 11] = [
    "ANY",
    "ONE",
    "TWO",
    "THREE",
    "QUORUM",
    "ALL",
    "LOCAL_QUORUM",
    "EACH_QUORUM",
    "SERIAL",
    "LOCAL_SERIAL",
    "LOCAL_ONE",
];
const LEVELS: [Consistency; 11] = [
    Consistency::Any,
    Consistency::One,
    Consistency::Two,
    Consistency::Three,
    Consistency::Quorum,
    Consistency::All,
    Consistency::LocalQuorum,
    Consistency::EachQuorum,
    Consistency::Serial,
    Consistency::LocalSerial,
    Consistency::LocalOne,
];

impl Consistency {
    /// The level's name as CQL writes it, such as `LOCAL_QUORUM`.
    pub fn as_str(self) -> &'static str {
        Self::name(self as u16)
    }

    pub(crate) fn name(code: u16) -> &'static str {
        NAMES.get(code as usize).copied().unwrap_or("UNKNOWN")
    }

    /// Parses a level's name, in any case.
    pub fn parse(s: &str) -> Option<Self> {
        NAMES.iter().position(|n| n.eq_ignore_ascii_case(s)).and_then(|i| LEVELS.get(i).copied())
    }
}

impl std::fmt::Display for Consistency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The notations of the protocol, read off a body; `None` is a body too
/// short for what it claims.
pub(crate) trait Notation<'a> {
    fn short(&mut self) -> Option<u16>;
    fn string(&mut self) -> Option<&'a [u8]>;
    fn short_bytes(&mut self) -> Option<&'a [u8]>;
    /// `[bytes]`: `Some(None)` is null.
    fn value(&mut self) -> Option<Option<&'a [u8]>>;
    fn string_list(&mut self) -> Option<()>;
}

impl<'a> Notation<'a> for Reader<'a> {
    #[inline(always)]
    fn short(&mut self) -> Option<u16> {
        self.array::<2>().map(u16::from_be_bytes)
    }
    #[inline]
    fn string(&mut self) -> Option<&'a [u8]> {
        let n = self.short()?;
        self.bytes(n as usize)
    }
    #[inline]
    fn short_bytes(&mut self) -> Option<&'a [u8]> {
        self.string()
    }
    #[inline(always)]
    fn value(&mut self) -> Option<Option<&'a [u8]>> {
        let n = self.i32()?;
        if n < 0 {
            return Some(None);
        }
        self.bytes(n as usize).map(Some)
    }
    fn string_list(&mut self) -> Option<()> {
        let n = self.short()?;
        for _ in 0..n {
            self.string()?;
        }
        Some(())
    }
}

/// Writes the notations into a request body.
pub(crate) trait Put {
    fn put_short(&mut self, v: u16);
    fn put_string(&mut self, s: &str);
    fn put_long_string(&mut self, s: &str);
    fn put_short_bytes(&mut self, b: &[u8]);
}

impl Put for Vec<u8> {
    #[inline(always)]
    fn put_short(&mut self, v: u16) {
        self.extend_from_slice(&v.to_be_bytes());
    }
    #[inline]
    fn put_string(&mut self, s: &str) {
        self.put_short(s.len() as u16);
        self.extend_from_slice(s.as_bytes());
    }
    #[inline]
    fn put_long_string(&mut self, s: &str) {
        self.extend_from_slice(&(s.len() as i32).to_be_bytes());
        self.extend_from_slice(s.as_bytes());
    }
    #[inline]
    fn put_short_bytes(&mut self, b: &[u8]) {
        self.put_short(b.len() as u16);
        self.extend_from_slice(b);
    }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// Parses an ERROR body of protocol `version`.
pub(crate) fn parse_error(body: &[u8], version: u8) -> Error {
    let mut r = Reader::new(body);
    let (Some(code), Some(message)) = (r.i32(), r.string()) else {
        return MALFORMED;
    };
    let mut e = DbError { code, message: text(message), ..DbError::default() };
    use crate::error::code as c;
    // The details are read where present; a server that leaves them out
    // still gets its code and message through.
    match code {
        c::UNAVAILABLE => {
            e.consistency = r.short().unwrap_or(0);
            e.block_for = r.i32().unwrap_or(0);
            e.received = r.i32().unwrap_or(0);
        }
        c::WRITE_TIMEOUT => {
            e.consistency = r.short().unwrap_or(0);
            e.received = r.i32().unwrap_or(0);
            e.block_for = r.i32().unwrap_or(0);
            e.write_type = r.string().map(text).unwrap_or_default();
        }
        c::READ_TIMEOUT => {
            e.consistency = r.short().unwrap_or(0);
            e.received = r.i32().unwrap_or(0);
            e.block_for = r.i32().unwrap_or(0);
            e.data_present = r.u8().unwrap_or(0) != 0;
        }
        c::READ_FAILURE => {
            e.consistency = r.short().unwrap_or(0);
            e.received = r.i32().unwrap_or(0);
            e.block_for = r.i32().unwrap_or(0);
            e.failures = failures(&mut r, version);
            e.data_present = r.u8().unwrap_or(0) != 0;
        }
        c::WRITE_FAILURE => {
            e.consistency = r.short().unwrap_or(0);
            e.received = r.i32().unwrap_or(0);
            e.block_for = r.i32().unwrap_or(0);
            e.failures = failures(&mut r, version);
            e.write_type = r.string().map(text).unwrap_or_default();
        }
        c::FUNCTION_FAILURE | c::ALREADY_EXISTS => {
            e.keyspace = r.string().map(text).unwrap_or_default();
            e.table = r.string().map(text).unwrap_or_default();
        }
        c::UNPREPARED => {
            e.statement_id = r.short_bytes().map(<[u8]>::to_vec).unwrap_or_default();
        }
        _ => {}
    }
    Error::Db(Box::new(e))
}

/// How many nodes failed: a count up to v4, from v5 a map of each node's
/// address to its reason, counted.
fn failures(r: &mut Reader<'_>, version: u8) -> i32 {
    let n = r.i32().unwrap_or(0);
    if version >= 5 {
        for _ in 0..n.max(0) {
            let Some(len) = r.u8() else { break };
            if r.bytes(len as usize).is_none() || r.short().is_none() {
                break;
            }
        }
    }
    n
}
