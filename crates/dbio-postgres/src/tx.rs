//! Transactions and savepoints.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::proto;
use dbio_core::connect::Connect;
use std::borrow::Cow;

/// How a large object is opened, as `lo_open`'s mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoMode {
    /// Reading, as of the transaction's snapshot.
    Read,
    /// Writing; reads see what was written.
    Write,
    /// Both.
    ReadWrite,
}

impl LoMode {
    pub(crate) fn flags(self) -> i32 {
        match self {
            LoMode::Read => 0x40000,
            LoMode::Write => 0x20000,
            LoMode::ReadWrite => 0x60000,
        }
    }
}

/// What one statement of a large object reads or writes at most, so that a
/// large read or write is a series of statements of a megabyte, not one
/// that holds it all in memory on both ends.
pub(crate) const LO_CHUNK: usize = 1 << 20;

/// An isolation level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationLevel {
    /// `READ UNCOMMITTED`, which PostgreSQL runs as `READ COMMITTED`.
    ReadUncommitted,
    /// `READ COMMITTED`.
    ReadCommitted,
    /// `REPEATABLE READ`.
    RepeatableRead,
    /// `SERIALIZABLE`.
    Serializable,
}

/// A transaction's characteristics. Only these declared values reach the
/// `BEGIN` text, so nothing a caller passes is interpolated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxOptions {
    /// The isolation level, or the session's default.
    pub isolation: Option<IsolationLevel>,
    /// `READ ONLY`.
    pub read_only: bool,
    /// `DEFERRABLE`, which matters only for a serializable read-only one.
    pub deferrable: bool,
    /// CockroachDB's `AS OF SYSTEM TIME`: the whole transaction reads at a
    /// time in the past, set by its `BEGIN`. PostgreSQL refuses it.
    pub as_of: Option<TxAsOf>,
}

/// The time a CockroachDB transaction reads at, in its `BEGIN ... AS OF
/// SYSTEM TIME`. Only numbers reach the text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxAsOf {
    /// `follower_read_timestamp()`: the most recent time any replica can
    /// serve, so the reads go to the nearest one.
    FollowerRead,
    /// This time, which must be within the garbage collection window.
    At(std::time::SystemTime),
    /// This long before the transaction starts.
    Ago(std::time::Duration),
}

impl TxAsOf {
    fn write(self, w: &mut Vec<u8>) {
        use std::io::Write as _;
        w.extend_from_slice(b" AS OF SYSTEM TIME ");
        // Writes into a Vec cannot fail.
        let _ = match self {
            TxAsOf::FollowerRead => w.write_all(b"follower_read_timestamp()"),
            TxAsOf::At(t) => {
                let nanos: i128 = match t.duration_since(std::time::UNIX_EPOCH) {
                    Ok(d) => d.as_nanos() as i128,
                    Err(e) => -(e.duration().as_nanos() as i128),
                };
                write!(w, "'{nanos}.0000000000'")
            }
            TxAsOf::Ago(d) => write!(w, "'-{}us'", d.as_micros()),
        };
    }
}

impl TxOptions {
    pub(crate) fn write_begin(&self, w: &mut Vec<u8>) {
        w.extend_from_slice(b"BEGIN");
        if let Some(l) = self.isolation {
            w.extend_from_slice(match l {
                IsolationLevel::ReadUncommitted => b" ISOLATION LEVEL READ UNCOMMITTED" as &[u8],
                IsolationLevel::ReadCommitted => b" ISOLATION LEVEL READ COMMITTED",
                IsolationLevel::RepeatableRead => b" ISOLATION LEVEL REPEATABLE READ",
                IsolationLevel::Serializable => b" ISOLATION LEVEL SERIALIZABLE",
            });
        }
        if self.read_only {
            w.extend_from_slice(b" READ ONLY");
        }
        if self.deferrable {
            w.extend_from_slice(b" DEFERRABLE");
        }
        if let Some(a) = self.as_of {
            a.write(w);
        }
    }
}

pub(crate) fn savepoint_name(depth: u32) -> String {
    format!("dbio_sp_{depth}")
}

impl<S: Connect> Core<S> {
    /// Starts a transaction, or a savepoint inside one, and returns its depth.
    pub(crate) async fn begin(&mut self, opts: TxOptions) -> Result<u32> {
        self.check()?;
        let depth = self.tx_depth + 1;
        if depth == 1 {
            self.pending_begin = Some(opts);
        } else {
            self.batch_execute(&format!("SAVEPOINT {}", savepoint_name(depth))).await?;
        }
        self.tx_depth = depth;
        Ok(depth)
    }

    pub(crate) async fn commit(&mut self, depth: u32) -> Result<()> {
        self.tx_depth = depth - 1;
        if depth > 1 {
            return self.batch_execute(&format!("RELEASE SAVEPOINT {}", savepoint_name(depth))).await;
        }
        if self.pending_begin.take().is_some() {
            return Ok(());
        }
        if self.begin_failed {
            self.begin_failed = false;
            return Err(Error::TxNotBegun);
        }
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if self.status == b'I' {
            // The server says no transaction is open: a statement of the
            // transaction's own, such as `RELEASE SAVEPOINT ...; COMMIT`,
            // already ended it. Nothing is left to commit, and no round trip.
            return Ok(());
        }
        proto::query(&mut self.io.wbuf, &["COMMIT"]);
        self.flush().await?;
        let (tag, s, e) = self.recv().await?;
        let rolled_back = match tag {
            b'C' => self.body(s, e).starts_with(b"ROLLBACK"),
            _ => return Err(self.unexpected(tag, s, e).await),
        };
        let (s, _) = self.expect(b'Z').await?;
        self.status = self.io.byte(s).unwrap_or(b'I');
        if rolled_back { Err(Error::TxRolledBack) } else { Ok(()) }
    }

    pub(crate) async fn rollback(&mut self, depth: u32) -> Result<()> {
        match self.rollback_sql(depth) {
            Ok(Some(sql)) => self.batch_execute(&sql).await,
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// What dropping an unsettled transaction does without waiting: the
    /// rollback is queued, to go out ahead of the connection's next
    /// statement, and its reply skipped.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn rollback_later(&mut self, depth: u32) {
        if let Ok(Some(sql)) = self.rollback_sql(depth) {
            let begin = self.pending_begin.take();
            debug_assert!(begin.is_none());
            proto::query(&mut self.io.wbuf, &[&sql]);
            self.owed += 1;
        }
    }

    /// Settles the bookkeeping of a rollback to `depth` and returns the SQL
    /// still to run, if any.
    fn rollback_sql(&mut self, depth: u32) -> Result<Option<Cow<'static, str>>> {
        self.tx_depth = depth - 1;
        if depth > 1 {
            if self.begin_failed || self.is_closed() {
                return Ok(None);
            }
            let sp = savepoint_name(depth);
            return Ok(Some(format!("ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp}").into()));
        }
        if self.pending_begin.take().is_some() {
            return Ok(None);
        }
        if self.begin_failed {
            self.begin_failed = false;
            return Ok(None);
        }
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if self.status == b'I' {
            return Ok(None); // already ended, as for a commit
        }
        Ok(Some(Cow::Borrowed("ROLLBACK")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn begin_text() {
        let text = |o: TxOptions| {
            let mut w = Vec::new();
            o.write_begin(&mut w);
            String::from_utf8(w).unwrap_or_default()
        };
        assert_eq!(text(TxOptions::default()), "BEGIN");
        let o = TxOptions { read_only: true, as_of: Some(TxAsOf::Ago(Duration::from_secs(10))), ..Default::default() };
        assert_eq!(text(o), "BEGIN READ ONLY AS OF SYSTEM TIME '-10000000us'");
        // Windows keeps time in steps of 100 ns.
        let o = TxOptions { as_of: Some(TxAsOf::At(UNIX_EPOCH + Duration::from_nanos(500))), ..Default::default() };
        assert_eq!(text(o), "BEGIN AS OF SYSTEM TIME '500.0000000000'");
        let o = TxOptions { as_of: Some(TxAsOf::FollowerRead), ..Default::default() };
        assert_eq!(text(o), "BEGIN AS OF SYSTEM TIME follower_read_timestamp()");
    }
}
