//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_oracle::Result<()> {
//! use dbio_oracle::kinetio::Conn;
//!
//! let mut conn = Conn::connect("oracle://app:secret@localhost/FREEPDB1").await?;
//! let n: i32 = conn.query_scalar("SELECT COUNT(*) FROM users WHERE active = :1", &(true,)).await?;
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
//! arranged here without waiting: unread rows are read
//! before the connection's next request, and a transaction dropped
//! unsettled sends its rollback at once, or behind the replies still
//! unread. A future dropped while it waits on the socket, such as one a
//! timeout cancels, leaves the connection closed: where its exchange stood
//! is unknown.

use crate::config::Config;
use crate::conn::{Core, RawRows};
use crate::error::{BatchError, Error, Result};
use crate::logminer::{
    ADD_FIRST_SQL, ADD_MORE_SQL, COLS_SQL, Charsets, ColumnMeta, END_SQL, Event, KEY_SQL, LOGS_SQL, LogMinerOptions,
    MineState, MinedRow, SESSION_SQL, START_SQL, Start, TableMeta, contents_sql,
};
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::TxOptions;
use crate::types::{FromSql, RefCursor};
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

/// A connection to Oracle Database on the kinetio runtime.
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

/// A LOB that [`Conn::lob`] found, read and written in pieces through its
/// locator: a call a piece, so a LOB larger than memory streams.
pub struct Lob<'c> {
    core: &'c mut Core<KStream>,
}

impl Lob<'_> {
    lob_api!(async; awaiting);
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
        !c.is_closed() && c.tx_depth == 0 && (owed || c.is_idle())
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

/// Committed changes read from the redo log with LogMiner: see
/// [`logminer`](crate::logminer).
#[derive(Debug)]
pub struct LogMinerStream {
    conn: Conn,
    state: MineState,
    opts: LogMinerOptions,
    contents: String,
    pdb_mode: bool,
    logs: String,
    log_ends: Vec<usize>,
    /// The statement that writes out the redo before a window; empty
    /// without a flush table.
    flush: String,
}

impl LogMinerStream {
    logminer_api!(async; awaiting);
}

impl Conn {
    /// Turns the connection into a [`LogMinerStream`] that reads committed
    /// changes from the redo log: see [`logminer`](crate::logminer).
    pub async fn logminer_stream(self, opts: &LogMinerOptions) -> Result<LogMinerStream> {
        LogMinerStream::open(self, opts).await
    }
}
