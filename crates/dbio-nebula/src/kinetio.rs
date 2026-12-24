//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_nebula::Result<()> {
//! use dbio_nebula::kinetio::Conn;
//!
//! let mut conn = Conn::connect("nebula://root:nebula@localhost:9669/social").await?;
//! let rs = conn.execute("FETCH PROP ON person 'ada' YIELD person.name AS name", &()).await?;
//! for row in rs.rows() {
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
//! A future dropped while it waits on the socket, such as one a timeout
//! cancels, leaves the connection closed: where its exchange stood is
//! unknown.

use crate::config::Config;
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::meta::{HostInfo, HostKind, MetaCore, PartInfo, SchemaInfo, SpaceInfo};
use crate::row::{FromRow, Params, ResultSet, Row};
use crate::scan::{ScanCore, ScanOptions};
use crate::value::FromValue;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

/// A NebulaGraph session on the kinetio runtime.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<KStream>,
}

impl Conn {
    conn_api!(async; awaiting);
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.drop_close();
    }
}

/// A connection to the meta service: the cluster's spaces, schemas, hosts
/// and partitions, and scans of a space straight from its storage hosts.
#[derive(Debug)]
pub struct Meta {
    pub(crate) core: MetaCore<KStream>,
    pub(crate) config: Config,
}

impl Meta {
    meta_api!(async; awaiting);
}

impl Drop for Meta {
    fn drop(&mut self) {
        self.core.close();
    }
}

/// A scan of a space's vertices or edges, a page at a time.
#[derive(Debug)]
pub struct Scan {
    pub(crate) core: ScanCore<KStream>,
}

impl Scan {
    scan_api!(async; awaiting);
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.core.close();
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

/// A stream of a tag's vertices, or an edge type's edges, found by
/// polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
