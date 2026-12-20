//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_mssql::Result<()> {
//! use dbio_mssql::kinetio::Conn;
//!
//! let mut conn = Conn::connect("sqlserver://app:secret@localhost?database=app").await?;
//! let n: i32 = conn.query_scalar("SELECT COUNT(*) FROM users WHERE active = @p1", &(true,)).await?;
//! let mut rows = conn.query("SELECT id, name FROM users", &()).await?;
//! while let Some(row) = rows.next().await? {
//!     let name: &str = row.get(1)?;
//! #   let _ = name;
//! }
//! # let _ = n;
//! # Ok(())
//! # }
//! ```
//!
//! A connection belongs to the kinetio core that opened it, as kinetio's
//! sockets do; give each core its own [`Pool`].
//!
//! # Dropping things part-way
//!
//! `Drop` cannot wait, so what the blocking API does at once on drop is
//! arranged here without waiting: unread rows or batch results are read
//! before the connection's next request, and a transaction dropped
//! unsettled sends its rollback at once, or behind the replies still
//! unread. A future dropped while it waits on the socket, such as one a
//! timeout cancels, leaves the connection closed: where its exchange stood
//! is unknown.

use crate::batch::RawBatch;
use crate::bulk::BulkOptions;
use crate::cdc::{CdcOptions, CdcState, Event, Lsn};
use crate::config::Config;
use crate::conn::{Core, RawRows};
use crate::error::{Error, Result};
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::TxOptions;
use crate::types::FromSql;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

/// A connection to SQL Server or Azure SQL on the kinetio runtime.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<KStream>,
}

impl Conn {
    conn_api!(async; awaiting);
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.close_now();
    }
}

/// The rows of a query, read from the socket as they are asked for.
/// Dropped before the end, the rest are read before the next request.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, KStream>,
}

impl Rows<'_> {
    rows_api!(async; awaiting);
}

impl Drop for Rows<'_> {
    fn drop(&mut self) {
        self.raw.abandon();
    }
}

/// A transaction, or a savepoint inside one, dereferencing to the
/// [`Conn`]. Dropped neither committed nor rolled back, it sends its
/// rollback at once.
pub struct Transaction<'c> {
    conn: &'c mut Conn,
    depth: u32,
    done: bool,
}

impl Transaction<'_> {
    tx_api!(async; awaiting);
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
        if !self.done {
            self.conn.core.rollback_later(self.depth);
        }
    }
}

/// A bulk load under way, from [`Conn::bulk_insert`]. Dropped unfinished,
/// the load is abandoned before the connection's next request: `Drop`
/// cannot wait to tell the server now.
pub struct BulkInsert<'c> {
    conn: &'c mut Conn,
}

impl BulkInsert<'_> {
    bulk_api!(async; awaiting);
}

impl Drop for BulkInsert<'_> {
    fn drop(&mut self) {
        let bulk = &mut self.conn.core.bulk;
        bulk.dropped = bulk.open;
    }
}

/// Statements queued to go out in one request, built by [`Conn::batch`].
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    err: Option<Error>,
}

impl<'c> Batch<'c> {
    batch_api!(async; awaiting);
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            conn.core.batch_cancel();
        }
    }
}

/// The results of a sent [`Batch`], read in order. Dropped before the end,
/// the rest are read before the next request.
pub struct BatchResults<'c> {
    raw: RawBatch<'c, KStream>,
}

impl BatchResults<'_> {
    batch_results_api!(async; awaiting);
}

impl Drop for BatchResults<'_> {
    fn drop(&mut self) {
        self.raw.abandon();
    }
}

/// Opens and readies connections for a kinetio [`Pool`].
pub struct Manager {
    config: Config,
}

impl Manager {
    /// A manager that opens connections with `config`.
    pub fn new(config: Config) -> Self {
        Self { config }
    }
}

/// An idle connection is looked at on the socket only after this long.
const CHECK_AFTER: Duration = Duration::from_secs(1);

impl LocalManage for Manager {
    type Conn = Conn;
    type Error = Error;

    async fn connect(&self) -> Result<Conn> {
        Conn::connect_config(&self.config).await
    }

    async fn recycle(&self, conn: &mut Conn, idle: Duration) -> bool {
        let c = &mut conn.core;
        if c.owed_rest || c.owed_replies > 0 || c.owed_rollback.is_some() {
            // Work dropped unfinished: its replies are read now.
            return c.settle().await.is_ok() && c.is_idle();
        }
        !conn.is_closed() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        // Unread replies are fine: `recycle` reads them. A transaction left
        // open is not.
        let c = &conn.core;
        let owed = c.owed_rest || c.owed_replies > 0 || c.owed_rollback.is_some();
        !c.is_closed() && c.tx_depth == 0 && !c.pending_begin && (owed || c.is_idle())
    }
}

/// A pool of connections for one kinetio core.
pub type Pool = LocalPool<Manager>;
/// A connection lent by a kinetio [`Pool`].
pub type PooledConn = LocalPooled<Manager>;

/// Builds a pool for the current kinetio core from a connection string.
pub fn pool(params: &str, config: PoolConfig) -> Result<Pool> {
    Ok(Pool::new(Manager::new(params.parse()?), config))
}

/// A change data capture stream, from [`Conn::cdc_stream`].
///
/// Changes come a transaction at a time, in commit order: each
/// [`Event::Change`] with its row before and after, read with
/// [`Row::get`](crate::Row::get), then [`Event::Commit`], whose position is
/// what to save. Once warm, a poll and its changes allocate nothing.
pub struct CdcStream {
    conn: Conn,
    state: CdcState,
}

impl CdcStream {
    cdc_api!(async; awaiting);
}
