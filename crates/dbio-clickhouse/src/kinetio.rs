//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a query
//! costs the same one write, one round trip and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_clickhouse::Result<()> {
//! use dbio_clickhouse::kinetio::Conn;
//!
//! let mut conn = Conn::connect("clickhouse://default:@localhost:9000/default").await?;
//! let n: u64 = conn.query_scalar("SELECT count() FROM system.tables WHERE database = ?", &("system",)).await?;
//! let mut rows = conn.query("SELECT number, toString(number) FROM numbers(10)", &()).await?;
//! while let Some(row) = rows.next().await? {
//!     let s: &str = row.get(1)?;
//! #   let _ = s;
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
//! arranged here without waiting: unread rows are read before the
//! connection's next request. An insert dropped before its end closes the
//! connection, as the blocking one does. A future dropped while it waits
//! on the socket, such as one a timeout cancels, leaves the connection
//! closed: where its exchange stood is unknown.

use crate::cdc::{Change, PollOptions, PollState};
use crate::column::Column;
use crate::config::Config;
use crate::conn::{Core, RawRows};
use crate::error::{Error, Result};
use crate::query::{ExternalTable, Progress, ServerLog};
use crate::row::{FromRow, InsertRow, Params, Row};
use crate::types::FromSql;
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::{Duration, Instant};

/// A connection to ClickHouse on the kinetio runtime.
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

/// The rows of a query, read block by block. Dropped before the end, the
/// rest are read before the next request.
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

/// An insert under way. Dropped without [`end`](Insert::end), it closes
/// the connection.
pub struct Insert<'c> {
    conn: &'c mut Conn,
    done: bool,
}

impl Insert<'_> {
    insert_api!(async; awaiting);
}

impl Drop for Insert<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.conn.core.close_now();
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
        let c = &mut conn.core;
        if c.owed_rest {
            // Rows dropped unread: their reply is read now.
            return c.settle().await.is_ok() && c.is_idle();
        }
        !conn.is_closed() && (idle < CHECK_AFTER || conn.check_conn())
    }

    fn is_reusable(&self, conn: &mut Conn) -> bool {
        // Unread rows are fine: `recycle` reads them.
        let c = &conn.core;
        !c.is_closed() && (c.owed_rest || c.is_idle())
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

impl Conn {
    /// Turns the connection into a stream of a table's new rows, found by
    /// polling; see [`cdc`](crate::cdc).
    pub async fn poll_stream(self, opts: &PollOptions) -> Result<PollStream> {
        PollStream::open(self, opts).await
    }
}

/// A table's new rows as changes, found by polling; see
/// [`cdc`](crate::cdc). It owns its connection.
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: PollState,
}

impl PollStream {
    poll_api!(async; awaiting; awaiting; sleep);
}
