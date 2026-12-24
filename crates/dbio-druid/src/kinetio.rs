//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same round trips and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_druid::Result<()> {
//! use dbio_druid::kinetio::Conn;
//!
//! let mut conn = Conn::connect("druid://localhost:8888").await?;
//! let mut rows = conn.query("SELECT channel, page FROM wikipedia WHERE added > ?", &(10,)).await?;
//! while let Some(row) = rows.next().await? {
//!     let name: &str = row.get("page")?;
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
//! cancels, leaves the connection closed, where its exchange stood being
//! unknown; the client's next request opens another.

use crate::config::Config;
use crate::conn::{Core, RawRows, Statement, Task};
use crate::error::{Error, Result};
use crate::row::{Column, FromRow, Params, Row};
use crate::value::FromValue;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

/// A Druid client on the kinetio runtime.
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

/// A query's rows, read as they arrive.
///
/// Dropping it before the end closes the connection and cancels the query
/// on Druid before the client's next request, or when the client is closed.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, KStream>,
}

impl Rows<'_> {
    rows_api!(async; awaiting);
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
        // Context set by the last borrower is not the next one's.
        c.clear_context();
        if c.owes() && !c.is_closed() {
            // A query whose rows were dropped unread is cancelled now.
            c.settle().await;
        }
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

impl crate::conn::Pause for KStream {
    async fn pause(d: Duration) {
        ::kinetio::time::sleep(d).await;
    }
}

/// A stream of a datasource's rows, found by polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
