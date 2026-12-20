//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same one write, one round trip and no allocation. Sockets go
//! through kinetio's driver (io_uring on Linux); nothing is copied between the socket
//! and the connection's buffers.
//!
//! ```no_run
//! # async fn demo() -> dbio_mysql::Result<()> {
//! use dbio_mysql::kinetio::Conn;
//!
//! let mut conn = Conn::connect("mysql://app:secret@localhost/app").await?;
//! let n: i64 = conn.query_scalar("SELECT COUNT(*) FROM users WHERE active = ?", &(true,)).await?;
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
//! before the connection's next command, and a transaction dropped
//! unsettled queues its rollback and sends it at once. A future dropped
//! while it waits on the socket, such as one a timeout cancels, leaves the
//! connection closed: where its exchange stood is unknown.

use crate::batch::RawBatch;
use crate::binlog::{BinlogOptions, BinlogState, BinlogStatus, Event, GtidSet, PositionRef, TableMap};
use crate::cache::Statement;
use crate::config::Config;
use crate::conn::{CancelToken, Core, RawRows, ToStatement};
use crate::error::{Error, Result};
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::TxOptions;
use crate::types::FromSql;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

/// A connection to a MySQL or MariaDB server on the kinetio runtime.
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

impl CancelToken {
    /// Sends `KILL QUERY` from a kinetio core.
    pub async fn cancel_async(&self) -> Result<()> {
        self.send::<KStream>().await
    }
}

/// The rows of a query, read from the socket as they are asked for.
/// Dropped before the end, the rest are read before the next command.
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
/// [`Conn`]. `BEGIN` travels with the first statement. Dropped neither
/// committed nor rolled back, it queues its rollback and sends it at once.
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
            self.conn.core.flush_now();
        }
    }
}

/// Statements queued to go out in one write, built by [`Conn::batch`].
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    begins: u8,
    err: Option<Error>,
}

impl<'c> Batch<'c> {
    batch_api!(async; awaiting);
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            conn.core.batch_cancel(self.begins);
        }
    }
}

/// The results of a sent [`Batch`], read in order. Dropped before the end,
/// the rest are read before the next command.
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

/// A binary log stream, from [`Conn::binlog_stream`]: a change data
/// capture source.
///
/// Changes come a transaction at a time, in commit order:
/// [`Event::Begin`], the tables mapped and each event's rows, then
/// [`Event::Commit`], whose [`position`](crate::binlog::Commit::position)
/// is what to save; [`gtid_set`](Self::gtid_set) is the alternative where
/// the server uses GTIDs. Rows are read in place from the event: once each
/// table is mapped, a change allocates nothing.
pub struct BinlogStream {
    conn: Conn,
    state: BinlogState,
}

impl BinlogStream {
    binlog_api!(async; awaiting);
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
        if !conn.core.owed.is_empty() || !conn.core.io.wbuf.is_empty() {
            // Work dropped unfinished: its replies are read now.
            return conn.core.settle().await.is_ok() && conn.core.is_idle();
        }
        !conn.is_closed() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        // Unread replies are fine: `recycle` reads them. A transaction left
        // open is not.
        let c = &conn.core;
        !c.is_closed() && c.tx_depth == 0 && !c.pending_begin && (!c.owed.is_empty() || c.is_idle())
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

#[allow(unused_imports)]
use {FromSql as _, Statement as _};
