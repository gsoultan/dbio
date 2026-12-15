//! Transactions and savepoints.

use crate::conn::Conn;
use crate::error::{Error, Result};
use std::ops::{Deref, DerefMut};

/// An isolation level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationLevel {
    /// `READ UNCOMMITTED`.
    ReadUncommitted,
    /// `READ COMMITTED`.
    ReadCommitted,
    /// `REPEATABLE READ`, InnoDB's default.
    RepeatableRead,
    /// `SERIALIZABLE`.
    Serializable,
}

/// A transaction's characteristics. Only these declared values reach the
/// statements that start it, so nothing a caller passes is interpolated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxOptions {
    /// The isolation level, or the session's default.
    pub isolation: Option<IsolationLevel>,
    /// `READ ONLY`.
    pub read_only: bool,
    /// `WITH CONSISTENT SNAPSHOT`: take the snapshot now rather than at the
    /// first read.
    pub consistent_snapshot: bool,
}

impl TxOptions {
    fn isolation_sql(&self) -> &'static str {
        match self.isolation {
            None => "",
            Some(IsolationLevel::ReadUncommitted) => "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
            Some(IsolationLevel::ReadCommitted) => "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            Some(IsolationLevel::RepeatableRead) => "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            Some(IsolationLevel::Serializable) => "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        }
    }

    fn begin_sql(&self) -> &'static str {
        match (self.consistent_snapshot, self.read_only) {
            (false, false) => "BEGIN",
            (false, true) => "START TRANSACTION READ ONLY",
            (true, false) => "START TRANSACTION WITH CONSISTENT SNAPSHOT",
            (true, true) => "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
        }
    }
}

/// A transaction, or a savepoint inside one. It dereferences to the
/// [`Conn`], so every statement method runs inside it.
///
/// `BEGIN` is not sent when the transaction starts: it travels in front of
/// the first statement, in the same write, so a transaction costs one round
/// trip fewer, and one that runs nothing sends nothing. MySQL runs each
/// command it is sent whatever happened to the one before, so should that
/// `BEGIN` fail, the statement behind it has run outside a transaction: the
/// statement returns [`Error::TxNotBegun`] and the connection is closed.
///
/// Unlike PostgreSQL, a statement that fails inside a MySQL transaction
/// does not abort it; a deadlock rolls the whole transaction back.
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
            self.pending_begin = true;
            self.isolation_sql = opts.isolation_sql();
            self.begin_sql = opts.begin_sql();
        } else {
            self.savepoint_cmd("SAVEPOINT ", depth)?;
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

    fn savepoint_cmd(&mut self, verb: &str, depth: u32) -> Result<()> {
        use std::fmt::Write;
        let mut sql = std::mem::take(&mut self.scratch);
        sql.clear();
        let _ = write!(sql, "{verb}dbio_sp_{depth}");
        let r = self.run_text(&sql).map(|_| ());
        self.scratch = sql;
        r
    }

    fn end_tx(&mut self, sql: &str) -> Result<()> {
        self.run_text(sql).map(|_| ())
    }
}

impl Transaction<'_> {
    /// Commits.
    pub fn commit(mut self) -> Result<()> {
        self.done = true;
        self.conn.tx_depth = self.depth - 1;
        if self.depth > 1 {
            return self.conn.savepoint_cmd("RELEASE SAVEPOINT ", self.depth);
        }
        if std::mem::take(&mut self.conn.pending_begin) {
            return Ok(());
        }
        self.conn.end_tx("COMMIT")
    }

    /// Rolls back.
    pub fn rollback(mut self) -> Result<()> {
        self.done = true;
        self.rollback_inner()
    }

    fn rollback_inner(&mut self) -> Result<()> {
        self.conn.tx_depth = self.depth - 1;
        if self.conn.broken {
            return Err(Error::Closed);
        }
        if self.depth > 1 {
            self.conn.savepoint_cmd("ROLLBACK TO SAVEPOINT ", self.depth)?;
            return self.conn.savepoint_cmd("RELEASE SAVEPOINT ", self.depth);
        }
        if std::mem::take(&mut self.conn.pending_begin) {
            return Ok(());
        }
        self.conn.end_tx("ROLLBACK")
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
