//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a statement
//! costs the same round trips and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_elastic::Result<()> {
//! use dbio_elastic::kinetio::Conn;
//!
//! let mut conn = Conn::connect("http://elastic:secret@localhost:9200").await?;
//! let found = conn.search("books", r#"{"query":{"match":{"title":"rust"}}}"#).await?;
//! for hit in found.hits() {
//!     println!("{} {}", hit.id, hit.source);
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
use crate::conn::{Core, RawPit, RawRows, RawScroll};
use crate::error::{Error, Result};
use crate::poll::Change;
use crate::result::{
    Bulk, BulkResult, Info, MgetResult, MultiSearch, MultiSearchResult, Refresh, SearchResult, WriteResult,
};
use crate::row::{Column, FromRow, Params, Row};
use crate::value::FromValue;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

/// An Elasticsearch or OpenSearch client on the kinetio runtime.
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

/// A SQL query's rows, read a page at a time.
///
/// Dropping it before the end closes the query's cursor before the
/// client's next request, or when the client is closed.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, KStream>,
}

impl Rows<'_> {
    rows_api!(async; awaiting);
}

/// A scroll over a search's hits, a page at a time.
///
/// Dropping it before the end clears the scroll before the client's next
/// request, or when the client is closed.
pub struct Scroll<'c> {
    pub(crate) raw: RawScroll<'c, KStream>,
}

impl Scroll<'_> {
    scroll_api!(async; awaiting);
}

/// A point-in-time search, a page at a time.
///
/// Dropping it before the end closes the point in time before the
/// client's next request, or when the client is closed.
pub struct PitSearch<'c> {
    pub(crate) raw: RawPit<'c, KStream>,
}

impl PitSearch<'_> {
    pit_api!(async; awaiting);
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
        if c.owes() && !c.is_closed() {
            // A cursor or scroll left open is closed now.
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

/// A stream of an index's new documents, found by polling; see
/// [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
