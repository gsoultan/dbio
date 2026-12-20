//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a command
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_mongo::Result<()> {
//! use dbio_mongo::{doc, kinetio::Conn};
//!
//! let mut conn = Conn::connect("mongodb://localhost:27017/shop").await?;
//! let mut items = conn.collection("shop", "items");
//! items.insert_one(&doc! { "_id": 1, "name": "widget" }).await?;
//! let mut cur = items.find(&doc! { "name": "widget" }).await?;
//! while let Some(d) = cur.next().await? {
//!     let name: &str = d.get("name")?;
//! #   let _ = name;
//! }
//! # Ok(())
//! # }
//! ```
//!
//! A connection belongs to the kinetio core that opened it, as kinetio's
//! sockets do; give each core its own [`Pool`].
//!
//! # Dropping things part-way
//!
//! A cursor dropped before its end is killed with the connection's next
//! request, as the blocking one is. A future dropped while it waits on the
//! socket, such as one a timeout cancels, leaves the connection closed:
//! where its exchange stood is unknown.

use crate::bson::{Array, Doc, Document, FromDoc, ObjectId, ToBson};
use crate::config::Config;
use crate::conn::{Core, RawCursor};
use crate::error::{Error, Result};
use crate::gridfs::{RawDownload, UploadState};
use crate::options::{FindOptions, ServerInfo, TransactionOptions, UpdateOptions, UpdateResult};
use crate::watch::{ChangeEvent, ChangeStreamOptions, ResumeToken, Target, WatchState};
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

/// A connection to MongoDB on the kinetio runtime.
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

/// A transaction, from [`Conn::transaction`]: its commands go through
/// [`collection`](Self::collection) and [`run_command`](Self::run_command),
/// and are applied together at [`commit`](Self::commit). Dropped before
/// its end, it is aborted with the connection's next request; the
/// server aborts it too once it is older than its limit (60 seconds by
/// default). An error labelled
/// [`TransientTransactionError`](crate::Labels::TRANSIENT_TRANSACTION_ERROR)
/// (see [`Error::has_label`](crate::Error::has_label)) means the whole
/// transaction may be run again.
pub struct Transaction<'c> {
    conn: &'c mut Conn,
}

impl Transaction<'_> {
    tx_api!(async; awaiting);
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        self.conn.core.drop_txn();
    }
}

/// A GridFS bucket, from [`Conn::gridfs`].
pub struct GridFs<'c> {
    conn: &'c mut Conn,
    db: &'c str,
    bucket: &'c str,
    chunk: u32,
}

impl GridFs<'_> {
    gridfs_api!(async; awaiting);
}

/// A file being uploaded, from [`GridFs::open_upload`].
pub struct Upload<'c> {
    conn: &'c mut Conn,
    db: &'c str,
    bucket: &'c str,
    filename: &'c str,
    metadata: Option<&'c dyn Document>,
    st: UploadState,
}

impl Upload<'_> {
    upload_api!(async; awaiting);
}

/// A file being read, from [`GridFs::open_download`].
pub struct Download<'c> {
    raw: RawDownload<'c, KStream>,
}

impl Download<'_> {
    download_api!(async; awaiting);
}

/// A collection of a database, on a borrowed connection.
pub struct Collection<'c> {
    conn: &'c mut Conn,
    db: &'c str,
    name: &'c str,
}

impl Collection<'_> {
    collection_api!(async; awaiting);
}

/// The documents of a query, read batch by batch. Dropped before the end,
/// the server's cursor is killed with the connection's next request.
pub struct Cursor<'c> {
    pub(crate) raw: RawCursor<'c, KStream>,
}

impl Cursor<'_> {
    cursor_api!(async; awaiting);
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        self.raw.abandon();
    }
}

/// Opens and readies connections for a kinetio [`Pool`].
pub struct Manager {
    config: Config,
    monitor: Option<std::sync::Arc<crate::Monitor>>,
}

impl Manager {
    /// A manager that opens connections with `config`.
    pub fn new(config: Config) -> Self {
        Self { config, monitor: None }
    }

    /// A manager that opens connections to the servers `monitor` picks,
    /// and closes, rather than lends, one to a server that is no longer
    /// one the read preference allows.
    pub fn monitored(monitor: std::sync::Arc<crate::Monitor>) -> Self {
        Self { config: monitor.config().clone(), monitor: Some(monitor) }
    }
}

/// An idle connection is looked at on the socket only after this long.
const CHECK_AFTER: Duration = Duration::from_secs(1);

impl LocalManage for Manager {
    type Conn = Conn;
    type Error = Error;

    async fn connect(&self) -> Result<Conn> {
        match &self.monitor {
            Some(m) => Conn::connect_monitored(m).await,
            None => Conn::connect_config(&self.config).await,
        }
    }

    async fn recycle(&self, conn: &mut Conn, idle: Duration) -> bool {
        !conn.is_closed()
            && self.monitor.as_ref().is_none_or(|m| m.is_selectable(&conn.core.server.address))
            && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        let ok = !conn.core.is_closed();
        if let (false, Some(m)) = (ok, &self.monitor) {
            m.request_check();
        }
        ok
    }
}

/// A pool of connections for one kinetio core.
pub type Pool = LocalPool<Manager>;
/// A connection lent by a kinetio [`Pool`].
pub type PooledConn = LocalPooled<Manager>;

/// Builds a pool for the current kinetio core whose connections go to the
/// servers `monitor` picks.
pub fn pool_monitored(monitor: std::sync::Arc<crate::Monitor>, config: PoolConfig) -> Pool {
    Pool::new(Manager::monitored(monitor), config)
}

/// Builds a pool for the current kinetio core from a connection string.
pub fn pool(params: &str, config: PoolConfig) -> Result<Pool> {
    Ok(Pool::new(Manager::new(params.parse()?), config))
}

/// A change stream, from [`Conn::watch`]: a change data capture source.
///
/// Each event is read in place from the server's reply; its resume token
/// (and the stream's, [`resume_token`](Self::resume_token)) is what to save
/// to start a new stream after it. Once warm, reading events allocates
/// nothing.
pub struct ChangeStream {
    conn: Conn,
    state: WatchState,
}

impl ChangeStream {
    watch_api!(async; awaiting);
}
