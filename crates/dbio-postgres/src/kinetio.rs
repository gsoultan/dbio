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
//! # async fn demo() -> dbio_postgres::Result<()> {
//! use dbio_postgres::kinetio::Conn;
//!
//! let mut conn = Conn::connect("postgres://app:secret@localhost/app?sslmode=disable").await?;
//! let n: i64 = conn.query_scalar("SELECT count(*) FROM users WHERE active = $1", &(true,)).await?;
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
//! arranged here without waiting: unread rows or batch results are skipped
//! on the way to the connection's next reply, and a transaction dropped
//! unsettled queues its rollback and sends it at once. A future dropped
//! while it waits on the socket, such as one a timeout cancels, leaves the
//! connection closed: where its exchange stood is unknown.

use crate::backup::{BackupEvent, BackupState, BaseBackupOptions, Tablespace};
use crate::batch::RawBatch;
use crate::cache::Statement;
use crate::config::Config;
use crate::conn::{CancelToken, Core, Notification, RawRows, StreamState, ToStatement};
use crate::copy::RawCopyIn;
use crate::error::{DbError, Error, Result};
use crate::replication::{Commit, Event, Lsn, Relation, ReplState, ReplicationOptions, SlotInfo, SystemIdentity};
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::{LoMode, TxOptions};
use crate::types::FromSql;
use crate::types::Oid;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

/// A connection to a PostgreSQL server on the kinetio runtime.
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
    /// Sends the CancelRequest from a kinetio core.
    pub async fn cancel_async(&self) -> Result<()> {
        self.send::<KStream>().await
    }
}

/// The rows of a query that owns its connection: see
/// [`Conn::query_stream`].
#[derive(Debug)]
pub struct RowStream {
    conn: Conn,
    state: StreamState,
}

impl RowStream {
    row_stream_api!(async; awaiting);
}

/// The rows of a query, read from the socket as they are asked for.
/// Dropped before the end, the rest are skipped on the way to the
/// connection's next reply.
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

/// A large object opened in a transaction with
/// [`Transaction::lo_open`]: each call is a statement in that transaction.
pub struct LargeObject<'c> {
    conn: &'c mut Conn,
    fd: i32,
    closed: bool,
}

impl LargeObject<'_> {
    lo_api!(async; awaiting);
}

impl std::fmt::Debug for LargeObject<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LargeObject").field("fd", &self.fd).field("closed", &self.closed).finish()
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
        if !self.done {
            self.conn.core.rollback_later(self.depth);
            self.conn.core.flush_now();
        }
    }
}

/// Statements queued to be sent together under one Sync, built by
/// [`Conn::batch`].
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    err: Option<Error>,
}

impl<'c> Batch<'c> {
    batch_api!(async; awaiting);
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.conn.as_deref_mut() {
            c.core.batch_cancel();
        }
    }
}

/// The results of a batch, read in order. Dropped before the end, the rest
/// are skipped on the way to the connection's next reply.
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

/// A `COPY ... FROM STDIN` in progress, from [`Conn::copy_in`]. Dropped
/// unfinished, it queues CopyFail and sends it at once.
pub struct CopyIn<'c> {
    raw: RawCopyIn<'c, KStream>,
}

impl CopyIn<'_> {
    copy_api!(async; awaiting);
}

impl Drop for CopyIn<'_> {
    fn drop(&mut self) {
        if !self.raw.done {
            self.raw.abandon();
            self.raw.conn.flush_now();
        }
    }
}

/// A base backup being taken, from [`Conn::base_backup`].
///
/// [`next`](Self::next) yields each archive's start, its data and the
/// manifest, as the server sends them; write the data where the archive's
/// name says. Dropping it before the end closes the connection: the rest of
/// the backup is not read.
pub struct BaseBackup<'c> {
    core: &'c mut Core<KStream>,
    state: BackupState,
}

impl BaseBackup<'_> {
    backup_api!(async; awaiting);
}

impl std::fmt::Debug for BaseBackup<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaseBackup").field("state", &self.state).finish_non_exhaustive()
    }
}

impl Drop for BaseBackup<'_> {
    fn drop(&mut self) {
        self.state.abandon(self.core);
    }
}

/// A logical replication slot streamed through `pgoutput`, from
/// [`Conn::start_replication`]: a change data capture source.
///
/// Changes come a transaction at a time, in commit order:
/// [`Event::Begin`], each row's [`Event::Change`], then [`Event::Commit`],
/// whose [`position`](Commit::position) is what to save and
/// [`ack`](Self::ack). Until a position is acknowledged, a restart reads
/// again from the last one that was. Rows are decoded in place from the
/// read buffer: once each table has been seen, a change allocates nothing.
pub struct ReplicationStream {
    conn: Conn,
    state: ReplState,
}

impl ReplicationStream {
    replication_api!(async; awaiting);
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
        if conn.core.owed > 0 || !conn.core.io.wbuf.is_empty() {
            // Work dropped unfinished: its replies are read now.
            return conn.core.settle().await.is_ok() && conn.core.is_idle();
        }
        !conn.is_closed() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        // Unread replies are fine: `recycle` reads them. A transaction or
        // anything else left open is not.
        !conn.core.is_closed()
            && conn.core.tx_depth == 0
            && conn.core.pending_begin.is_none()
            && (conn.core.status == b'I' || conn.core.owed > 0)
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
use {Commit as _, DbError as _, FromSql as _, Notification as _, Statement as _};
