//! Transactions and savepoints.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::proto::PKT_SQL_BATCH;
use dbio_core::connect::Connect;

/// An isolation level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationLevel {
    /// `READ UNCOMMITTED`.
    ReadUncommitted,
    /// `READ COMMITTED`, SQL Server's default.
    ReadCommitted,
    /// `REPEATABLE READ`.
    RepeatableRead,
    /// `SNAPSHOT`, which the database must allow.
    Snapshot,
    /// `SERIALIZABLE`.
    Serializable,
}

/// A transaction's characteristics. Only these declared values reach the
/// statements that start it, so nothing a caller passes is interpolated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxOptions {
    /// The isolation level, or the session's.
    pub isolation: Option<IsolationLevel>,
}

impl TxOptions {
    /// The statements that start the transaction.
    pub(crate) fn begin_sql(&self) -> &'static str {
        match self.isolation {
            None => "BEGIN TRANSACTION",
            Some(IsolationLevel::ReadUncommitted) => {
                "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;BEGIN TRANSACTION"
            }
            Some(IsolationLevel::ReadCommitted) => "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;BEGIN TRANSACTION",
            Some(IsolationLevel::RepeatableRead) => "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;BEGIN TRANSACTION",
            Some(IsolationLevel::Snapshot) => "SET TRANSACTION ISOLATION LEVEL SNAPSHOT;BEGIN TRANSACTION",
            Some(IsolationLevel::Serializable) => "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;BEGIN TRANSACTION",
        }
    }
}

/// What ends a transaction that set an isolation level: SQL Server keeps
/// the level for the session, so the default is set back with the end.
const RESTORE: &str = ";SET TRANSACTION ISOLATION LEVEL READ COMMITTED";
const RESTORE_ALONE: &str = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";

impl<S: Connect> Core<S> {
    /// Starts a transaction, or a savepoint inside one, and returns its depth.
    pub(crate) async fn begin(&mut self, opts: TxOptions) -> Result<u32> {
        self.ready().await?;
        let depth = self.tx_depth + 1;
        if depth == 1 {
            self.pending_begin = true;
            self.begin_sql = opts.begin_sql();
            self.restore_isolation = opts.isolation.is_some();
            self.aborted = false;
        } else {
            let sql = self.savepoint_sql("SAVE TRANSACTION ", depth);
            let r = self.simple(&sql).await;
            self.scratch = sql;
            r?;
        }
        self.tx_depth = depth;
        Ok(depth)
    }

    /// `verb` and the savepoint's name, in the connection's reused string.
    fn savepoint_sql(&mut self, verb: &str, depth: u32) -> String {
        use std::fmt::Write;
        let mut sql = std::mem::take(&mut self.scratch);
        sql.clear();
        let _ = write!(sql, "{verb}dbio_sp_{depth}");
        sql
    }

    /// The statement that rolls back to `depth`.
    pub(crate) fn rollback_sql(&mut self, depth: u32) -> String {
        if depth > 1 {
            return self.savepoint_sql("ROLLBACK TRANSACTION ", depth);
        }
        let mut sql = std::mem::take(&mut self.scratch);
        sql.clear();
        sql.push_str("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION");
        if std::mem::take(&mut self.restore_isolation) {
            sql.push_str(RESTORE);
        }
        sql
    }

    pub(crate) async fn commit(&mut self, depth: u32) -> Result<()> {
        self.tx_depth = depth - 1;
        if depth > 1 {
            // A savepoint has nothing to release in SQL Server.
            return if self.aborted { Err(Error::TxAborted) } else { Ok(()) };
        }
        let restore = std::mem::take(&mut self.restore_isolation);
        if std::mem::take(&mut self.aborted) {
            if restore {
                self.simple(RESTORE_ALONE).await?;
            }
            return Err(Error::TxAborted);
        }
        if std::mem::take(&mut self.pending_begin) {
            return Ok(());
        }
        let sql = if restore {
            "COMMIT TRANSACTION;SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
        } else {
            "COMMIT TRANSACTION"
        };
        self.simple(sql).await.map(drop)
    }

    pub(crate) async fn rollback(&mut self, depth: u32) -> Result<()> {
        self.tx_depth = depth - 1;
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if depth > 1 && self.aborted {
            // The whole transaction is gone already; its end reports it.
            return Ok(());
        }
        if depth == 1 {
            self.aborted = false;
            if std::mem::take(&mut self.pending_begin) {
                self.restore_isolation = false;
                return Ok(());
            }
        }
        let sql = self.rollback_sql(depth);
        let r = self.simple(&sql).await;
        self.scratch = sql;
        r.map(drop)
    }

    /// What dropping an unsettled transaction does without waiting: the
    /// rollback is sent now if the socket takes it at once, its reply read
    /// before the next request; behind unread replies, it is sent then.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn rollback_later(&mut self, depth: u32) {
        self.tx_depth = depth - 1;
        if self.is_closed() || (depth > 1 && self.aborted) {
            return;
        }
        if depth == 1 {
            self.aborted = false;
            if std::mem::take(&mut self.pending_begin) {
                self.restore_isolation = false;
                return;
            }
        }
        if self.owed_rest || self.owed_replies > 0 || self.owed_rollback.is_some() {
            self.owed_rollback = Some(self.owed_rollback.map_or(depth, |d| d.min(depth)));
            return;
        }
        let sql = self.rollback_sql(depth);
        self.write_batch(&sql);
        self.scratch = sql;
        match dbio_core::transport::poll_once(self.io.send(PKT_SQL_BATCH)) {
            Some(Ok(())) => self.owed_replies += 1,
            _ => {
                self.broken = true;
                self.io.stream.shutdown();
            }
        }
    }
}
