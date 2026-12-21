//! Transactions and savepoints.

use crate::conn::{Core, Owed, Source};
use crate::error::{Error, Result};
use dbio_core::connect::Connect;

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
    pub(crate) fn isolation_sql(&self) -> &'static str {
        match self.isolation {
            None => "",
            Some(IsolationLevel::ReadUncommitted) => "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
            Some(IsolationLevel::ReadCommitted) => "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            Some(IsolationLevel::RepeatableRead) => "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            Some(IsolationLevel::Serializable) => "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        }
    }

    pub(crate) fn begin_sql(&self) -> &'static str {
        match (self.consistent_snapshot, self.read_only) {
            (false, false) => "BEGIN",
            (false, true) => "START TRANSACTION READ ONLY",
            (true, false) => "START TRANSACTION WITH CONSISTENT SNAPSHOT",
            (true, true) => "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
        }
    }
}

impl<S: Connect> Core<S> {
    /// Starts a transaction, or a savepoint inside one, and returns its depth.
    pub(crate) async fn begin(&mut self, opts: TxOptions) -> Result<u32> {
        self.check().await?;
        let depth = self.tx_depth + 1;
        if depth == 1 {
            self.pending_begin = true;
            self.isolation_sql = opts.isolation_sql();
            self.begin_sql = opts.begin_sql();
        } else {
            self.savepoint_cmd("SAVEPOINT ", depth).await?;
        }
        self.tx_depth = depth;
        Ok(depth)
    }

    async fn savepoint_cmd(&mut self, verb: &str, depth: u32) -> Result<()> {
        let sql = self.savepoint_sql(verb, depth);
        let r = self.run_text(&sql).await.map(|_| ());
        self.scratch = sql;
        r
    }

    /// `verb` and the savepoint's name, in the connection's reused string.
    fn savepoint_sql(&mut self, verb: &str, depth: u32) -> String {
        use std::fmt::Write;
        let mut sql = std::mem::take(&mut self.scratch);
        sql.clear();
        let _ = write!(sql, "{verb}dbio_sp_{depth}");
        sql
    }

    pub(crate) async fn commit(&mut self, depth: u32) -> Result<()> {
        self.tx_depth = depth - 1;
        if depth > 1 {
            return self.savepoint_cmd("RELEASE SAVEPOINT ", depth).await;
        }
        if std::mem::take(&mut self.pending_begin) {
            return Ok(());
        }
        self.run_text("COMMIT").await.map(|_| ())
    }

    pub(crate) async fn rollback(&mut self, depth: u32) -> Result<()> {
        self.tx_depth = depth - 1;
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if depth > 1 {
            self.savepoint_cmd("ROLLBACK TO SAVEPOINT ", depth).await?;
            return self.savepoint_cmd("RELEASE SAVEPOINT ", depth).await;
        }
        if std::mem::take(&mut self.pending_begin) {
            return Ok(());
        }
        self.run_text("ROLLBACK").await.map(|_| ())
    }

    /// What dropping an unsettled transaction does without waiting: the
    /// rollback is queued, and its replies read before the next command.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn rollback_later(&mut self, depth: u32) {
        self.tx_depth = depth - 1;
        if self.is_closed() {
            return;
        }
        let seq = self.io.seq;
        if depth > 1 {
            for verb in ["ROLLBACK TO SAVEPOINT ", "RELEASE SAVEPOINT "] {
                let sql = self.savepoint_sql(verb, depth);
                Self::write_query(&mut self.io, sql.as_bytes());
                self.scratch = sql;
                self.owed.push_back(Owed::Reply { seq: 1, src: Source::Text });
            }
        } else if !std::mem::take(&mut self.pending_begin) {
            Self::write_query(&mut self.io, b"ROLLBACK");
            self.owed.push_back(Owed::Reply { seq: 1, src: Source::Text });
        }
        self.io.seq = seq;
    }
}
