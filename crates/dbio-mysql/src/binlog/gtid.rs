//! Global transaction IDs: MySQL's sets of ranges per server UUID, and
//! MariaDB's last sequence number per replication domain.

use crate::error::{Error, Result};
use std::fmt;

/// MariaDB's global transaction ID: `domain-server-sequence`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MariaDbGtid {
    /// The replication domain.
    pub domain: u32,
    /// The server that wrote it.
    pub server_id: u32,
    /// Its number in the domain.
    pub sequence: u64,
}

impl fmt::Display for MariaDbGtid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.domain, self.server_id, self.sequence)
    }
}

/// A MySQL transaction's ID: the server UUID and its number on it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MySqlGtid {
    /// The server UUID.
    pub sid: [u8; 16],
    /// The transaction's number.
    pub gno: i64,
}

impl fmt::Display for MySqlGtid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_uuid(f, &self.sid)?;
        write!(f, ":{}", self.gno)
    }
}

/// A transaction's ID, MySQL's or MariaDB's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Gtid {
    /// MySQL's `uuid:number`.
    MySql(MySqlGtid),
    /// MariaDB's `domain-server-sequence`.
    MariaDb(MariaDbGtid),
}

impl fmt::Display for Gtid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Gtid::MySql(g) => g.fmt(f),
            Gtid::MariaDb(g) => g.fmt(f),
        }
    }
}

fn write_uuid(f: &mut fmt::Formatter<'_>, sid: &[u8; 16]) -> fmt::Result {
    for (i, b) in sid.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            f.write_str("-")?;
        }
        write!(f, "{b:02x}")?;
    }
    Ok(())
}

type Uuid = [u8; 16];
/// Start inclusive, end exclusive.
type Range = (i64, i64);

/// A set of transactions: what a stream resumes after.
///
/// MySQL's form is `uuid:1-5:7,uuid:1-3` (`gtid_executed`), MariaDB's
/// `0-1-100,1-2-5` (`gtid_slave_pos`). Adding the next transaction of a
/// range extends it in place, so a stream that tracks its set allocates
/// nothing per transaction once each server and domain has been seen.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GtidSet {
    /// MySQL: each UUID with its ranges, start inclusive, end exclusive, in
    /// order; the UUIDs sorted.
    mysql: Vec<(Uuid, Vec<Range>)>,
    /// MariaDB: each domain's last GTID, sorted by domain.
    mariadb: Vec<MariaDbGtid>,
}

impl GtidSet {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the set holds nothing.
    pub fn is_empty(&self) -> bool {
        self.mysql.is_empty() && self.mariadb.is_empty()
    }

    /// Whether the set holds MariaDB GTIDs.
    pub fn is_mariadb(&self) -> bool {
        !self.mariadb.is_empty()
    }

    /// Adds a transaction.
    pub fn add(&mut self, g: Gtid) {
        match g {
            Gtid::MySql(g) => self.add_mysql(g.sid, g.gno, g.gno.saturating_add(1)),
            Gtid::MariaDb(g) => match self.mariadb.binary_search_by_key(&g.domain, |x| x.domain) {
                Ok(i) => {
                    if let Some(x) = self.mariadb.get_mut(i) {
                        *x = g;
                    }
                }
                Err(i) => self.mariadb.insert(i, g),
            },
        }
    }

    /// Adds the range `start..end` of `sid`'s transactions, merging it with
    /// those it touches.
    fn add_mysql(&mut self, sid: [u8; 16], start: i64, end: i64) {
        if start < 1 || end <= start {
            return;
        }
        let i = match self.mysql.binary_search_by(|(s, _)| s.cmp(&sid)) {
            Ok(i) => i,
            Err(i) => {
                self.mysql.insert(i, (sid, Vec::with_capacity(1)));
                i
            }
        };
        let Some((_, list)) = self.mysql.get_mut(i) else { return };
        // The common case: the next number after the last range.
        if let Some(last) = list.last_mut() {
            if last.1 == start {
                last.1 = end;
                return;
            }
            if last.1 < start {
                list.push((start, end));
                return;
            }
        }
        let mut s = start;
        let mut e = end;
        let first = list.partition_point(|r| r.1 < s);
        let mut j = first;
        while let Some(r) = list.get(j) {
            if r.0 > e {
                break;
            }
            s = s.min(r.0);
            e = e.max(r.1);
            j += 1;
        }
        list.splice(first..j, [(s, e)]);
    }

    /// MySQL's binary form, as `COM_BINLOG_DUMP_GTID` takes it.
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.mysql.len() as u64).to_le_bytes());
        for (sid, list) in &self.mysql {
            out.extend_from_slice(sid);
            out.extend_from_slice(&(list.len() as u64).to_le_bytes());
            for &(s, e) in list {
                out.extend_from_slice(&s.to_le_bytes());
                out.extend_from_slice(&e.to_le_bytes());
            }
        }
    }

    /// The length of [`encode`](Self::encode)'s output.
    pub(crate) fn encoded_len(&self) -> usize {
        8 + self.mysql.iter().map(|(_, l)| 24 + 16 * l.len()).sum::<usize>()
    }
}

impl fmt::Display for GtidSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, g) in self.mariadb.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            g.fmt(f)?;
        }
        for (i, (sid, list)) in self.mysql.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write_uuid(f, sid)?;
            for &(s, e) in list {
                if e - 1 > s {
                    write!(f, ":{s}-{}", e - 1)?;
                } else {
                    write!(f, ":{s}")?;
                }
            }
        }
        Ok(())
    }
}

fn bad() -> Error {
    Error::Config("a GTID set is MySQL's uuid:1-5:7,... or MariaDB's domain-server-sequence,...")
}

fn parse_uuid(s: &str) -> Result<[u8; 16]> {
    let mut sid = [0u8; 16];
    let mut n = 0;
    let mut hi: Option<u8> = None;
    for c in s.bytes() {
        if c == b'-' {
            continue;
        }
        let v = (c as char).to_digit(16).ok_or_else(bad)? as u8;
        match hi.take() {
            None => hi = Some(v),
            Some(h) => {
                *sid.get_mut(n).ok_or_else(bad)? = h << 4 | v;
                n += 1;
            }
        }
    }
    if n != 16 || hi.is_some() {
        return Err(bad());
    }
    Ok(sid)
}

impl std::str::FromStr for GtidSet {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let s: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        let mut set = GtidSet::new();
        if s.is_empty() {
            return Ok(set);
        }
        let mysql = s.contains(':');
        for part in s.split(',') {
            if mysql {
                let mut fields = part.split(':');
                let sid = parse_uuid(fields.next().ok_or_else(bad)?)?;
                let mut any = false;
                for f in fields {
                    any = true;
                    let (lo, hi) = f.split_once('-').unwrap_or((f, f));
                    let start: i64 = lo.parse().map_err(|_| bad())?;
                    let end: i64 = hi.parse().map_err(|_| bad())?;
                    if start < 1 || end < start || end == i64::MAX {
                        return Err(bad());
                    }
                    set.add_mysql(sid, start, end + 1);
                }
                if !any {
                    return Err(bad());
                }
            } else {
                let mut it = part.split('-');
                let (Some(d), Some(sv), Some(q), None) = (it.next(), it.next(), it.next(), it.next()) else {
                    return Err(bad());
                };
                let g = MariaDbGtid {
                    domain: d.parse().map_err(|_| bad())?,
                    server_id: sv.parse().map_err(|_| bad())?,
                    sequence: q.parse().map_err(|_| bad())?,
                };
                if set.mariadb.iter().any(|x| x.domain == g.domain) {
                    return Err(bad());
                }
                set.add(Gtid::MariaDb(g));
            }
        }
        Ok(set)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_sets() {
        let s: GtidSet =
            "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5:7, 3e11fa47-71ca-11e1-9e33-c80aa9429563:2".parse().unwrap();
        assert_eq!(s.to_string(), "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5:7,3e11fa47-71ca-11e1-9e33-c80aa9429563:2");
        let mut s = s;
        let sid = parse_uuid("3e11fa47-71ca-11e1-9e33-c80aa9429562").unwrap();
        s.add(Gtid::MySql(MySqlGtid { sid, gno: 6 }));
        assert!(s.to_string().starts_with("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7,"));
        s.add(Gtid::MySql(MySqlGtid { sid, gno: 9 }));
        s.add(Gtid::MySql(MySqlGtid { sid, gno: 8 }));
        assert!(s.to_string().starts_with("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-9,"));
        let mut enc = Vec::new();
        s.encode(&mut enc);
        assert_eq!(enc.len(), s.encoded_len());
        for bad in
            ["x:1", "3e11fa47-71ca-11e1-9e33-c80aa9429562", "3e11fa47-71ca-11e1-9e33-c80aa9429562:0", "3e11fa47:1"]
        {
            assert!(bad.parse::<GtidSet>().is_err(), "{bad}");
        }
    }

    #[test]
    fn mariadb_sets() {
        let mut s: GtidSet = "1-2-5,0-1-100".parse().unwrap();
        assert_eq!(s.to_string(), "0-1-100,1-2-5");
        s.add(Gtid::MariaDb(MariaDbGtid { domain: 0, server_id: 1, sequence: 101 }));
        assert_eq!(s.to_string(), "0-1-101,1-2-5");
        assert!("0-1".parse::<GtidSet>().is_err());
        assert!("0-1-2,0-1-3".parse::<GtidSet>().is_err());
    }
}
