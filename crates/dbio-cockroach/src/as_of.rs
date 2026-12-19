//! `AS OF SYSTEM TIME`.

use std::fmt::{self, Write};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A point in the past to read at, with `AS OF SYSTEM TIME`. Reads at a past
/// time take no locks, wait for no writes, and can be served by the nearest
/// replica instead of the leaseholder.
///
/// Its [`Display`](fmt::Display) is the clause, to put after a `SELECT`'s
/// `FROM`: `write!(sql, "SELECT v FROM t {} WHERE k = $1", AsOf::Ago(d))`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsOf {
    /// The most recent time any replica can serve reads at,
    /// `follower_read_timestamp()`: the read goes to the nearest replica.
    FollowerRead,
    /// This time, which must be within the garbage collection window.
    At(SystemTime),
    /// This long before the statement runs.
    Ago(Duration),
    /// A bounded staleness read: the freshest time, no older than this, that
    /// the nearest replica can serve without waiting. Only a statement
    /// reading one row by its key, outside an explicit transaction, takes it.
    MaxStaleness(Duration),
}

impl fmt::Display for AsOf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AS OF SYSTEM TIME ")?;
        match *self {
            AsOf::FollowerRead => f.write_str("follower_read_timestamp()"),
            AsOf::At(t) => {
                let nanos: i128 = match t.duration_since(UNIX_EPOCH) {
                    Ok(d) => d.as_nanos() as i128,
                    Err(e) => -(e.duration().as_nanos() as i128),
                };
                write!(f, "'{nanos}.0000000000'")
            }
            AsOf::Ago(d) => write!(f, "'-{}us'", d.as_micros()),
            AsOf::MaxStaleness(d) => write!(f, "with_max_staleness('{}us')", d.as_micros()),
        }
    }
}

impl AsOf {
    /// The same time in a transaction's `BEGIN`; a bounded staleness read
    /// has none.
    pub(crate) fn in_begin(self) -> Option<dbio_postgres::TxAsOf> {
        match self {
            AsOf::FollowerRead => Some(dbio_postgres::TxAsOf::FollowerRead),
            AsOf::At(t) => Some(dbio_postgres::TxAsOf::At(t)),
            AsOf::Ago(d) => Some(dbio_postgres::TxAsOf::Ago(d)),
            AsOf::MaxStaleness(_) => None,
        }
    }
}

/// Text written on the stack: room for any `SET TRANSACTION` an [`AsOf`]
/// makes.
pub(crate) struct StackStr {
    buf: [u8; 96],
    len: usize,
}

impl StackStr {
    /// `SET TRANSACTION AS OF SYSTEM TIME ...` for `at`.
    pub(crate) fn set_transaction(at: AsOf) -> Self {
        let mut s = StackStr { buf: [0; 96], len: 0 };
        // Cannot overflow: the longest clause is under 80 bytes.
        let _ = write!(s, "SET TRANSACTION {at}");
        s
    }

    pub(crate) fn as_str(&self) -> &str {
        self.buf.get(..self.len).and_then(|b| std::str::from_utf8(b).ok()).unwrap_or("")
    }
}

impl Write for StackStr {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let end = self.len + s.len();
        let dst = self.buf.get_mut(self.len..end).ok_or(fmt::Error)?;
        dst.copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clauses() {
        // Whole 100 ns: Windows keeps SystemTime no finer.
        let t = UNIX_EPOCH + Duration::from_nanos(1_700_000_000_123_456_700);
        assert_eq!(AsOf::At(t).to_string(), "AS OF SYSTEM TIME '1700000000123456700.0000000000'");
        assert_eq!(AsOf::Ago(Duration::from_secs(10)).to_string(), "AS OF SYSTEM TIME '-10000000us'");
        assert_eq!(
            AsOf::MaxStaleness(Duration::from_millis(5)).to_string(),
            "AS OF SYSTEM TIME with_max_staleness('5000us')"
        );
        assert_eq!(AsOf::FollowerRead.to_string(), "AS OF SYSTEM TIME follower_read_timestamp()");
        // The longest any of them can be still fits. The latest time is the
        // platform's: Windows' SystemTime ends in the year 30828.
        let mut secs = 1u64 << 62;
        let latest = loop {
            match UNIX_EPOCH.checked_add(Duration::from_secs(secs)) {
                Some(t) => break t,
                None => secs /= 2,
            }
        };
        for at in [
            AsOf::At(latest),
            AsOf::Ago(Duration::MAX),
            AsOf::MaxStaleness(Duration::MAX),
            AsOf::At(UNIX_EPOCH - Duration::from_secs(u32::MAX as u64)),
        ] {
            let s = StackStr::set_transaction(at);
            assert_eq!(s.as_str(), format!("SET TRANSACTION {at}"));
        }
    }
}
