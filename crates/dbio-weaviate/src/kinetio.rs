//! The async API on the kinetio runtime (feature `kinetio`: Linux, macOS
//! and Windows).
//!
//! The same connection as the blocking [`crate::Conn`], with the same
//! methods, awaited: both run one protocol implementation, so a request
//! costs the same round trips and no allocation.
//!
//! ```no_run
//! # async fn demo() -> dbio_weaviate::Result<()> {
//! use dbio_weaviate::{GetRequest, NearVector, kinetio::Conn};
//!
//! let mut conn = Conn::connect("weaviate://api-key@localhost:8080").await?;
//! let near = NearVector { vector: &[0.1, 0.2, 0.3], ..Default::default() };
//! let req = GetRequest { class: "Book", properties: &["title"], near_vector: Some(near), limit: 5, ..Default::default() };
//! let mut hits = conn.search(&req).await?;
//! while let Some(hit) = hits.next()? {
//!     println!("{} {}", hit.id, hit.get::<&str, _>("title")?);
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

use crate::admin::{BackupStatus, Reference};
use crate::aggregate::{Aggregate, Groups};
use crate::config::Config;
use crate::conn::Core;
use crate::error::{Error, Result};
use crate::filter::Where;
use crate::grpc::aggregate::{GrpcAggregate, GrpcGroups, GrpcReference};
use crate::grpc::{DeleteMany, Deleted, GrpcBatch, GrpcBatchReply, GrpcCore, GrpcHits, GrpcSearch, GrpcTenants};
use crate::result::{Batch, BatchResult, Meta, Object, Stored};
use crate::search::{GetRequest, Hits};
use dbio_core::kinetio::KStream;
use dbio_core::local_pool::{LocalManage, LocalPool, LocalPooled};
use dbio_core::pool::PoolConfig;
use std::time::Duration;

/// A Weaviate client on the kinetio runtime.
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

/// A client of Weaviate's gRPC API on the kinetio runtime. It stays on the
/// core that opened it.
#[derive(Debug)]
pub struct GrpcConn {
    pub(crate) core: GrpcCore<KStream>,
}

impl GrpcConn {
    grpc_api!(async; awaiting);
}

impl Drop for GrpcConn {
    fn drop(&mut self) {
        self.core.close_now();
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

impl crate::conn::Pause for KStream {
    async fn pause(d: std::time::Duration) {
        ::kinetio::time::sleep(d).await;
    }
}

/// A stream of a class's objects, found by polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(async; awaiting);
}
