//! Transactions and savepoints.

use crate::conn::Core;
use crate::error::Result;
use crate::proto::FN_COMMIT;
use dbio_core::connect::Connect;

/// An isolation level. Oracle has two; `READ COMMITTED` is its default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationLevel {
    /// `READ COMMITTED`.
    ReadCommitted,
    /// `SERIALIZABLE`.
    Serializable,
}

/// A transaction's characteristics. Only these declared values reach the
/// statement that starts it, so nothing a caller passes is interpolated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxOptions {
    /// The isolation level, or the session's.
    pub isolation: Option<IsolationLevel>,
    /// A read-only transaction: it sees the data as it was when it began.
    pub read_only: bool,
}

impl TxOptions {
    fn begin_sql(&self) -> Option<&'static str> {
        if self.read_only {
            return Some("SET TRANSACTION READ ONLY");
        }
        match self.isolation {
            None => None,
            Some(IsolationLevel::ReadCommitted) => Some("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"),
            Some(IsolationLevel::Serializable) => Some("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        }
    }
}

impl<S: Connect> Core<S> {
    /// Starts a transaction, or a savepoint inside one, and returns its
    /// depth. Oracle starts a transaction with its first change, so a plain
    /// one sends nothing: statements simply stop committing on their own.
    pub(crate) async fn begin(&mut self, opts: TxOptions) -> Result<u32> {
        self.check().await?;
        let depth = self.tx_depth + 1;
        if depth == 1 {
            if let Some(sql) = opts.begin_sql() {
                self.execute(sql, &()).await?;
            }
        } else {
            let sql = self.savepoint_sql("SAVEPOINT ", depth);
            let r = self.execute(&sql, &()).await;
            self.scratch = sql;
            r?;
        }
        self.tx_depth = depth;
        Ok(depth)
    }

    pub(crate) async fn commit(&mut self, depth: u32) -> Result<()> {
        self.tx_depth = depth - 1;
        if depth > 1 {
            // A savepoint has nothing to release in Oracle.
            return Ok(());
        }
        self.check().await?;
        self.simple(FN_COMMIT).await
    }

    pub(crate) async fn rollback(&mut self, depth: u32) -> Result<()> {
        self.tx_depth = depth - 1;
        self.check().await?;
        self.rollback_now(depth).await
    }
}
