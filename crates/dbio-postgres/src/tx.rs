//! Transactions and savepoints.

use crate::conn::Conn;
use crate::error::{Error, Result};
use crate::proto;
use std::ops::{Deref, DerefMut};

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
    }
}

/// A transaction, or a savepoint inside one. It dereferences to the
/// [`Conn`], so every statement method runs inside it.
///
/// `BEGIN` is not sent when the transaction starts: it travels in front of
/// the first statement, in the same write and the same Sync, so a
/// transaction costs one round trip fewer, and one that runs nothing sends
/// nothing. A `BEGIN` the server refuses takes that statement down with it;
/// from then until the transaction is settled every statement fails with
/// [`Error::TxNotBegun`].
///
/// Dropping a transaction that was neither committed nor rolled back rolls
/// it back at once, so a pooled connection never goes back idle in a
/// transaction holding locks.
pub struct Transaction<'c> {
    conn: &'c mut Conn,
    depth: u32,
    done: bool,
}

impl Conn {
    /// Starts a transaction, or a savepoint if one is already open.
    pub fn transaction(&mut self) -> Result<Transaction<'_>> {
        self.transaction_with(TxOptions::default())
    }

    /// Starts a transaction with the given characteristics. Inside a
    /// transaction this starts a savepoint, and the options are ignored.
    pub fn transaction_with(&mut self, opts: TxOptions) -> Result<Transaction<'_>> {
        self.check()?;
        let depth = self.tx_depth + 1;
        if depth == 1 {
            self.pending_begin = Some(opts);
        } else {
            let sp = savepoint_name(depth);
            self.batch_execute(&format!("SAVEPOINT {sp}"))?;
        }
        self.tx_depth = depth;
        Ok(Transaction { conn: self, depth, done: false })
    }

    /// Runs `f` in a transaction, committing if it returns `Ok` and rolling
    /// back if it returns an error or panics.
    pub fn transaction_fn<T, E: From<Error>>(
        &mut self,
        f: impl FnOnce(&mut Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let mut tx = self.transaction()?;
        let v = f(&mut tx)?;
        tx.commit()?;
        Ok(v)
    }
}

fn savepoint_name(depth: u32) -> String {
    format!("dbio_sp_{depth}")
}

impl Transaction<'_> {
    /// Commits. A transaction in which a statement failed is rolled back
    /// instead, and [`Error::TxRolledBack`] returned.
    pub fn commit(mut self) -> Result<()> {
        self.done = true;
        self.conn.tx_depth = self.depth - 1;
        if self.depth > 1 {
            return self.conn.batch_execute(&format!("RELEASE SAVEPOINT {}", savepoint_name(self.depth)));
        }
        if self.conn.pending_begin.take().is_some() {
            return Ok(());
        }
        if self.conn.begin_failed {
            self.conn.begin_failed = false;
            return Err(Error::TxNotBegun);
        }
        if self.conn.broken {
            return Err(Error::Closed);
        }
        proto::query(&mut self.conn.io.wbuf, &["COMMIT"]);
        self.conn.flush()?;
        let (tag, s, e) = self.conn.recv()?;
        let rolled_back = match tag {
            b'C' => self.conn.body(s, e).starts_with(b"ROLLBACK"),
            _ => return Err(self.conn.unexpected(tag, s, e)),
        };
        let (s, _) = self.conn.expect(b'Z')?;
        self.conn.status = self.conn.body(s, s + 1)[0];
        if rolled_back { Err(Error::TxRolledBack) } else { Ok(()) }
    }

    /// Rolls back.
    pub fn rollback(mut self) -> Result<()> {
        self.done = true;
        self.rollback_inner()
    }

    fn rollback_inner(&mut self) -> Result<()> {
        self.conn.tx_depth = self.depth - 1;
        if self.depth > 1 {
            if self.conn.begin_failed || self.conn.broken {
                return Ok(());
            }
            let sp = savepoint_name(self.depth);
            return self.conn.batch_execute(&format!("ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp}"));
        }
        if self.conn.pending_begin.take().is_some() {
            return Ok(());
        }
        if self.conn.begin_failed {
            self.conn.begin_failed = false;
            return Ok(());
        }
        if self.conn.broken {
            return Err(Error::Closed);
        }
        self.conn.batch_execute("ROLLBACK")
    }

    /// Starts a savepoint inside this transaction.
    pub fn savepoint(&mut self) -> Result<Transaction<'_>> {
        self.conn.transaction()
    }
}

impl Deref for Transaction<'_> {
    type Target = Conn;
    fn deref(&self) -> &Conn {
        self.conn
    }
}

impl DerefMut for Transaction<'_> {
    fn deref_mut(&mut self) -> &mut Conn {
        self.conn
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.done && self.rollback_inner().is_err() {
            // Whatever state the session is in is unknown now: never reuse it.
            self.conn.broken = true;
        }
    }
}
