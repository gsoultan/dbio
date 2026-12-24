//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a request
//! costs the same round trips and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_milvus::Result<()> {
//! use dbio_milvus::{Search, kinetio::Conn};
//!
//! let mut conn = Conn::connect("milvus://root:Milvus@localhost:19530").await?;
//! let query: &[f32] = &[0.1, 0.2, 0.3];
//! let search = Search { vectors: &[query], limit: 5, output_fields: &["title"], ..Default::default() };
//! let mut hits = conn.search("books", &search).await?;
//! while let Some(hit) = hits.next() {
//!     println!("{} {} {}", hit.id, hit.score, hit.fields.get::<&str>("title")?);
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

use crate::admin::{Grant, Grants, Members};
use crate::config::Config;
use crate::conn::Nap;
use crate::conn::{Core, Query, Search};
use crate::data::{Column, Hits, Mutation, Results};
use crate::error::{Error, Result};
use crate::import::{Import, ImportJob, ImportJobs};
use crate::iter::{HybridSearch, QueryIterator, SearchIterator};
use crate::rg::{ResourceGroup, ResourceGroupConfig};
use crate::schema::{CollectionInfo, CollectionOptions, Index, Indexes, LoadState, Names, Schema};
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

impl Nap for KStream {
    fn nap(d: Duration) -> impl std::future::Future<Output = ()> {
        kinetio::time::sleep(d)
    }
}

/// A Milvus client on the kinetio runtime.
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

/// A stream of a collection's rows, found by polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
