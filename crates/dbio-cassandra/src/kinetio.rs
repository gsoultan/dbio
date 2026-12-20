//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_cassandra::Result<()> {
//! use dbio_cassandra::kinetio::Conn;
//!
//! let mut conn = Conn::connect("cassandra://localhost:9042/shop").await?;
//! conn.execute("INSERT INTO items (id, name) VALUES (?, ?)", &(1, "widget")).await?;
//! let mut rows = conn.query("SELECT id, name FROM items", &()).await?;
//! while let Some(row) = rows.next().await? {
//!     let name: &str = row.get("name")?;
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
//! Rows dropped before their end cost nothing. A future dropped while it
//! waits on the socket, such as one a timeout cancels, leaves the
//! connection closed: where its exchange stood is unknown.

use crate::cdc::{
    COLUMNS_CQL, CdcOptions, CdcPosition, CdcState, Event, GENERATIONS_CQL, STREAMS_CQL, StreamIds, TableInfo, min_at,
    ms_ticks, ticks_time,
};
use crate::commitlog::{CommitLogOptions, CommitLogPosition, LogEvent, LogState, Schema, Step};
use crate::config::Config;
use crate::conn::{BatchKind, Core, RawRows};
use crate::error::{Error, Result};
use crate::meta::Columns;
use crate::row::{FromRow, Params, Row};
use crate::session::{Execute, ForEach, Node, QueryAll, QueryOpt, ReadTrace, Shared, Traced};
use crate::trace::Trace;
use crate::types::FromCql;
use crate::types::List;
use crate::types::Uuid;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

/// A connection to a Cassandra or ScyllaDB node on the kinetio runtime.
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

/// The rows of a query, read page by page.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, KStream>,
}

impl Rows<'_> {
    rows_api!(async; awaiting);
}

/// Statements sent together as one BATCH.
pub struct Batch<'c> {
    conn: &'c mut Conn,
    err: Option<Error>,
}

impl Batch<'_> {
    batch_api!(async; awaiting);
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
        !conn.is_closed() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        !conn.core.is_closed()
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

macro_rules! sleep {
    ($d:expr) => {
        ::kinetio::time::sleep($d).await
    };
}

/// Reads ScyllaDB's CDC logs; see [`cdc`](crate::cdc). It owns its
/// connection.
#[derive(Debug)]
pub struct CdcStream {
    conn: Conn,
    state: CdcState,
    opts: CdcOptions,
}

impl CdcStream {
    cdc_api!(async; awaiting; awaiting; sleep);
}

impl Conn {
    /// Turns the connection into a stream of the changes ScyllaDB's CDC
    /// logs hold for `opts`'s tables; see [`cdc`](crate::cdc).
    pub async fn cdc_stream(self, opts: &CdcOptions) -> Result<CdcStream> {
        CdcStream::open(self, opts).await
    }
}

/// Reads Apache Cassandra's commit log segments in `cdc_raw`; see
/// [`cdc`](crate::cdc). It owns its connection, which reads the schema.
#[derive(Debug)]
pub struct CommitLogStream {
    conn: Conn,
    state: LogState,
    schema: Schema,
    opts: CommitLogOptions,
}

impl CommitLogStream {
    commitlog_api!(async; awaiting; awaiting; sleep);
}

impl Conn {
    /// Turns the connection into a stream of the changes in the node's
    /// commit log segments; see [`cdc`](crate::cdc).
    pub async fn commitlog_stream(self, opts: &CommitLogOptions) -> Result<CommitLogStream> {
        CommitLogStream::open(self, opts).await
    }
}

/// Opens the connections a kinetio [`Session`] keeps to one node, or to
/// one shard of a ScyllaDB node.
pub struct NodeManager {
    config: Config,
    shard: Option<u16>,
}

impl LocalManage for NodeManager {
    type Conn = Conn;
    type Error = Error;

    async fn connect(&self) -> Result<Conn> {
        // The node picks the shard a connection lands on, the one with the
        // fewest: connections to others are held until one lands on the
        // shard wanted, then let go. Past a bound, any will do.
        let mut held = Vec::new();
        loop {
            let c = Conn::connect_config(&self.config).await?;
            let shards = c.core.shard.map_or(1, |s| s.1.shards);
            if self.shard.is_none()
                || c.core.shard.map(|s| s.0) == self.shard
                || held.len() + 1 >= crate::session::shard_tries(self.shard, shards)
            {
                return Ok(c);
            }
            held.push(c);
        }
    }

    async fn recycle(&self, conn: &mut Conn, idle: Duration) -> bool {
        !conn.is_closed() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        !conn.core.is_closed()
    }
}

pub(crate) struct Lender(LocalPool<NodeManager>);

impl crate::session::Lender for Lender {
    type S = KStream;
    type Lent = SessionConn;

    fn open(config: Config, shard: Option<u16>, size: usize) -> Self {
        let pc = PoolConfig { max_size: size, ..Default::default() };
        Lender(LocalPool::new(NodeManager { config, shard }, pc))
    }

    async fn lend(&self) -> Result<SessionConn> {
        self.0.get().await.map_err(crate::session::pool_error)
    }

    fn core(l: &mut SessionConn) -> &mut Core<KStream> {
        &mut l.core
    }

    fn close(&self) {
        self.0.close();
    }
}

/// A connection a kinetio [`Session`] lends, to one node; it goes back
/// when dropped.
pub type SessionConn = LocalPooled<NodeManager>;

/// A session over a whole cluster on the kinetio runtime, as
/// [`crate::Session`] is on the blocking API. Like its connections it
/// belongs to the core that opened it; clone it for the tasks there.
#[derive(Clone)]
pub struct Session {
    shared: Arc<Shared<Lender>>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session").field("nodes", &self.nodes().len()).finish_non_exhaustive()
    }
}

impl Session {
    session_api!(async; awaiting);
}
