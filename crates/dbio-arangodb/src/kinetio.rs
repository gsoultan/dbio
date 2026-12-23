//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a query
//! costs the same round trips and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_arangodb::Result<()> {
//! use dbio_arangodb::kinetio::Conn;
//!
//! let mut conn = Conn::connect("arangodb://root:secret@localhost:8529/shop").await?;
//! let mut books = conn.query("FOR b IN books FILTER b.year > @y RETURN b.title", &(("y", 2000),)).await?;
//! while let Some(row) = books.next().await? {
//!     let title: &str = row.get(0)?;
//!     println!("{title}");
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
use crate::conn::{Core, RawCursor};
use crate::error::{Error, Result};
use crate::result::{
    Batched, CollectionInfo, CollectionOptions, Document, EdgeDefinition, ImportOptions, ImportStats, Meta,
    QueryOptions, TransactionOptions, ViewInfo, WriteOptions,
};
use crate::row::{BindVars, FromRow, Row};
use crate::value::FromValue;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

/// An ArangoDB client on the kinetio runtime.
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

/// A query's results, read a batch at a time.
///
/// Dropping it before the end deletes the query's cursor before the
/// client's next request, or when the client is closed.
pub struct Cursor<'c> {
    pub(crate) raw: RawCursor<'c, KStream>,
}

impl Cursor<'_> {
    cursor_api!(async; awaiting);
}

cursor_debug!();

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
        if c.owes() && !c.is_closed() {
            // A cursor left open is deleted now.
            c.settle().await;
        }
        // A transaction left open is not the next borrower's: it is
        // aborted, or the client let go if that fails.
        if !conn.transaction_id().is_empty() && conn.abort().await.is_err() {
            return false;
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

/// A stream of a collection's new documents, found by polling; see
/// [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
