//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a query
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_neo4j::Result<()> {
//! use dbio_neo4j::kinetio::Conn;
//!
//! let mut conn = Conn::connect("bolt://neo4j:secret@localhost:7687").await?;
//! conn.execute("CREATE (:Item {name: $name})", &(("name", "widget"),)).await?;
//! let mut rows = conn.query("MATCH (i:Item) RETURN i.name AS name", &()).await?;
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
//! Records dropped before their end are read and let go by the next call.
//! A transaction dropped without a commit rolls back. A future dropped
//! while it waits on the socket, such as one a timeout cancels, leaves the
//! connection closed: where its exchange stood is unknown, and the server
//! rolls back the transaction it was in.

use crate::cluster::{AccessMode, Routing};
use crate::config::Config;
use crate::conn::{Core, Summary, TxConfig};
use crate::error::{Error, Result};
use crate::info::RoutingTable;
use crate::row::{Columns, FromRow, Params, Row};
use crate::types::FromBolt;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

macro_rules! sleep {
    ($d:expr) => {
        ::kinetio::time::sleep($d).await
    };
}

/// A connection to a Neo4j or Memgraph server on the kinetio runtime.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<KStream>,
}

impl Conn {
    conn_api!(async; awaiting);

    /// [`crate::Conn::execute_write`], awaited: the waits between retries
    /// are kinetio timers, so the core runs other tasks meanwhile.
    pub async fn execute_write<T, F>(&mut self, mut f: F) -> Result<T>
    where
        F: AsyncFnMut(&mut Transaction<'_>) -> Result<T>,
    {
        retry_body!(self, false, f, awaiting, sleep)
    }

    /// [`crate::Conn::execute_read`], awaited.
    pub async fn execute_read<T, F>(&mut self, mut f: F) -> Result<T>
    where
        F: AsyncFnMut(&mut Transaction<'_>) -> Result<T>,
    {
        retry_body!(self, true, f, awaiting, sleep)
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.close_now();
    }
}

/// The records of a query, fetched batch by batch.
pub struct Rows<'c> {
    pub(crate) core: &'c mut Core<KStream>,
}

impl Rows<'_> {
    rows_api!(async; awaiting);
}

/// A transaction. It derefs to its [`Conn`]; dropped without
/// [`Transaction::commit`], it rolls back.
pub struct Transaction<'c> {
    pub(crate) conn: &'c mut Conn,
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
        self.conn.core.drop_tx();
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
        !conn.is_closed() && !conn.in_transaction() && (idle < CHECK_AFTER || conn.check_conn())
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

/// A driver for a Neo4j cluster: it reads each database's routing table
/// from the routers, sends writes to the leader and spreads reads over the
/// followers, keeps idle connections to each member, and chains its
/// transactions with bookmarks so each sees the writes before it. A
/// member that does not answer leaves the table; a leader that changed
/// makes it read again.
pub struct Cluster {
    routing: Routing<Conn>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster").field("idle", &self.routing.idle.len()).finish_non_exhaustive()
    }
}

impl Cluster {
    cluster_api!(async; awaiting);

    /// Runs `f` in a write transaction on `database`'s leader (empty: the
    /// home database) and commits it. After a transient error, a leader
    /// that changed, or a member that went away, it runs `f` again in a new
    /// transaction on the member the table now names, waiting a second and
    /// then twice as long each time (with jitter), until
    /// [`Config::max_retry_time`] has passed. `f` may run more than once.
    pub async fn execute_write<T, F>(&mut self, database: &str, mut f: F) -> Result<T>
    where
        F: AsyncFnMut(&mut Transaction<'_>) -> Result<T>,
    {
        cluster_retry_body!(self, AccessMode::Write, database, f, awaiting, sleep)
    }

    /// [`Cluster::execute_write`] in a read-only transaction, on a
    /// follower when the cluster has one.
    pub async fn execute_read<T, F>(&mut self, database: &str, mut f: F) -> Result<T>
    where
        F: AsyncFnMut(&mut Transaction<'_>) -> Result<T>,
    {
        cluster_retry_body!(self, AccessMode::Read, database, f, awaiting, sleep)
    }
}

/// A stream of a label's nodes, or a type's relationships, found by
/// polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
