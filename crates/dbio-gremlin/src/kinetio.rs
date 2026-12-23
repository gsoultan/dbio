//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same one write and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_gremlin::Result<()> {
//! use dbio_gremlin::kinetio::Conn;
//!
//! let mut conn = Conn::connect("gremlin://localhost:8182/gremlin").await?;
//! let mut results = conn.submit("g.V().hasLabel(l).values('name')", &(("l", "person"),)).await?;
//! while let Some(v) = results.next().await? {
//!     let name: &str = v.get()?;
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

use crate::bytecode::Bytecode;
use crate::config::Config;
use crate::conn::{Core, Req};
use crate::error::{Error, Result};
use crate::graphson::{Bindings, FromValue, Value};
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

/// A Gremlin Server connection on the kinetio runtime.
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

/// A script's results, read as they are asked for: see [`Conn::submit`].
#[derive(Debug)]
pub struct Results<'c> {
    core: &'c mut Core<KStream>,
}

impl Results<'_> {
    results_api!(async; awaiting);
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
        !conn.is_closed() && !conn.in_session() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        // A connection let go of in a session goes: its transaction is
        // unknown.
        !conn.core.is_closed() && !conn.core.in_session()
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

/// A stream of a label's vertices or edges, found by polling; see
/// [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
