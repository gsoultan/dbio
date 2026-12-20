//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a command
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_redis::Result<()> {
//! use dbio_redis::kinetio::Conn;
//!
//! let mut conn = Conn::connect("redis://localhost:6379").await?;
//! conn.set("greeting", "hello").await?;
//! let v: Option<&str> = conn.get("greeting").await?;
//! # let _ = v;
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
//! arranged here without waiting: unread replies are read before the
//! connection's next command, and a dropped subscriber's unsubscribes go
//! out with it. A future dropped while it waits on the socket, such as one
//! a timeout cancels, leaves the connection closed: where its exchange
//! stood is unknown.

use crate::cdc::{EntryId, EntryOptions, EntryState, Event, KeyChange, KeyspaceOptions, Start};
use crate::cluster::{ClusterCore, NodeConn};
use crate::config::Config;
use crate::conn::{Core, Message, RawReplies, SUB_CHANNELS, SUB_PATTERNS, SUB_SHARDS};
use crate::error::{Error, Result};
use crate::resp::{ArgRef, Args, FromReply, ToArg};
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

#[allow(unused_imports)]
use crate::{conn::MessageKind, resp::Reply};

/// A connection to a Redis or Valkey server on the kinetio runtime.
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

impl NodeConn for Conn {
    type S = KStream;
    fn core(&mut self) -> &mut Core<KStream> {
        &mut self.core
    }
    fn wrap(core: Core<KStream>) -> Self {
        Conn { core }
    }
}

/// A Redis Cluster: each command goes to the master of its key's slot.
///
/// It holds a connection to each node it has sent a command to, opened
/// the first time. Like [`Conn`] it is used by one caller at a time.
pub struct Cluster {
    core: ClusterCore<Conn>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster").field("masters", &self.core.masters()).finish_non_exhaustive()
    }
}

impl Cluster {
    cluster_api!(async; awaiting);
}

/// Commands over a cluster's keys, built by [`Cluster::pipeline`]: split
/// by node and sent in one write to each. Dropped unsent, it is forgotten.
pub struct ClusterPipeline<'c> {
    cluster: &'c mut Cluster,
    err: Option<Error>,
}

impl<'c> ClusterPipeline<'c> {
    cluster_pipeline_api!(async; awaiting);
}

/// The replies of a sent [`ClusterPipeline`], read in the order the
/// commands were queued: each was read already, and is copied out.
pub struct ClusterReplies<'c> {
    cluster: &'c mut Cluster,
    next: usize,
}

impl ClusterReplies<'_> {
    cluster_replies_api!();
}

/// Commands queued to go out in one write. Dropped unsent, it is forgotten.
pub struct Pipeline<'c> {
    conn: Option<&'c mut Conn>,
    mark: usize,
    n: u32,
    atomic: bool,
    err: Option<Error>,
}

impl<'c> Pipeline<'c> {
    pipeline_api!(async; awaiting);
}

impl Drop for Pipeline<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            conn.core.io.wbuf.truncate(self.mark);
        }
    }
}

/// The replies of a sent [`Pipeline`], read in order. Dropped before the
/// end, the rest are read before the next command.
pub struct Replies<'c> {
    raw: RawReplies<'c, KStream>,
}

impl Replies<'_> {
    replies_api!(async; awaiting);
}

impl Drop for Replies<'_> {
    fn drop(&mut self) {
        self.raw.abandon();
    }
}

/// A connection subscribed to channels, from [`Conn::subscriber`]. Dropped,
/// its unsubscribes go out before the next command (RESP3), or the
/// connection is closed (RESP2).
pub struct Subscriber<'c> {
    conn: &'c mut Conn,
}

impl Subscriber<'_> {
    subscriber_api!(async; awaiting);
}

impl Drop for Subscriber<'_> {
    fn drop(&mut self) {
        if self.conn.core.subscribed != 0 && !self.conn.core.resp3 {
            self.conn.core.broken = true;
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
        if !conn.core.is_idle() {
            // Work dropped unfinished: its replies are read now.
            return conn.core.settle().await.is_ok() && conn.core.is_idle();
        }
        idle < CHECK_AFTER || conn.check_conn()
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        // Unread replies and a dropped subscriber are fine: `recycle` settles them.
        !conn.core.broken && !conn.core.io.interrupted && (conn.core.resp3 || conn.core.subscribed == 0)
    }
}

/// A pool of connections for one kinetio core.
pub type Pool = LocalPool<Manager>;
/// A connection lent by a kinetio [`Pool`].
pub type PooledConn = LocalPooled<Manager>;

/// Builds a pool for the current kinetio core from a URL.
pub fn pool(url: &str, config: PoolConfig) -> Result<Pool> {
    Ok(Pool::new(Manager::new(url.parse()?), config))
}

impl Conn {
    /// Turns the connection into a stream of the entries added to Redis
    /// streams: `XREAD`, or `XREADGROUP` in a consumer group. See
    /// [`crate::cdc`].
    pub async fn entry_stream(self, opts: &EntryOptions) -> Result<EntryStream> {
        awaiting!(EntryStream::open(self, opts))
    }

    /// Turns the connection into a stream of keyspace events: which key
    /// changed and how. See [`crate::cdc`].
    pub async fn keyspace_stream(self, opts: &KeyspaceOptions) -> Result<KeyspaceStream> {
        awaiting!(KeyspaceStream::open(self, opts))
    }
}

/// The entries added to Redis streams, as change events, from
/// [`Conn::entry_stream`]. It owns its connection.
#[derive(Debug)]
pub struct EntryStream {
    conn: Conn,
    state: EntryState,
    block: Duration,
}

impl EntryStream {
    entry_api!(async; awaiting; awaiting);

    /// The connection back, for other commands.
    pub fn into_conn(self) -> Conn {
        self.conn
    }
}

/// Keyspace events, as change events, from [`Conn::keyspace_stream`]. It
/// owns its connection, subscribed.
#[derive(Debug)]
pub struct KeyspaceStream {
    conn: Conn,
    prefix: String,
    db: String,
    last: (usize, usize),
    pinged: bool,
}

impl KeyspaceStream {
    keyspace_api!(async; awaiting; awaiting);
}

pub use crate::shared::SharedConn;

#[allow(unused_imports)]
use {ArgRef as _, Args as _, FromReply as _, ToArg as _};
