//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::cdc::{
    COLUMNS_CQL, CdcOptions, CdcPosition, CdcState, Event, GENERATIONS_CQL, STREAMS_CQL, StreamIds, TableInfo, min_at,
    ms_ticks, ticks_time,
};
use crate::commitlog::{CommitLogOptions, CommitLogPosition, LogEvent, LogState, Schema, Step};
use crate::config::Config;
use crate::conn::{BatchKind, Core, RawRows};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::meta::Columns;
use crate::row::{FromRow, Params, Row};
use crate::session::{Execute, ForEach, Node, QueryAll, QueryOpt, ReadTrace, Shared, Traced};
use crate::trace::Trace;
use crate::types::FromCql;
use crate::types::List;
use crate::types::Uuid;
use std::marker::PhantomData;
use std::sync::Arc;

/// A connection to a Cassandra or ScyllaDB node, on a blocking socket.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<Stream>,
}

impl Conn {
    conn_api!(; blocking);
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.close_now();
    }
}

/// The rows of a query, read page by page. Dropping it before the end
/// costs nothing: the server keeps no cursor between pages.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, Stream>,
}

impl Rows<'_> {
    rows_api!(; blocking);
}

/// Statements sent together as one BATCH.
pub struct Batch<'c> {
    conn: &'c mut Conn,
    err: Option<Error>,
}

impl Batch<'_> {
    batch_api!(; blocking);
}

macro_rules! sleep {
    ($d:expr) => {
        std::thread::sleep($d)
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
    cdc_api!(; blocking; now; sleep);
}

impl Conn {
    /// Turns the connection into a stream of the changes ScyllaDB's CDC
    /// logs hold for `opts`'s tables; see [`cdc`](crate::cdc).
    pub fn cdc_stream(self, opts: &CdcOptions) -> Result<CdcStream> {
        CdcStream::open(self, opts)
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
    commitlog_api!(; blocking; now; sleep);
}

impl Conn {
    /// Turns the connection into a stream of the changes in the node's
    /// commit log segments; see [`cdc`](crate::cdc).
    pub fn commitlog_stream(self, opts: &CommitLogOptions) -> Result<CommitLogStream> {
        CommitLogStream::open(self, opts)
    }
}

/// Opens the connections a [`Session`] keeps to one node, or to one shard
/// of a ScyllaDB node.
pub struct NodeManager {
    config: Config,
    shard: Option<u16>,
}

impl dbio_core::pool::Manage for NodeManager {
    type Conn = Conn;
    type Error = Error;

    fn connect(&self) -> Result<Conn> {
        // The node picks the shard a connection lands on, the one with the
        // fewest: connections to others are held until one lands on the
        // shard wanted, then let go. Past a bound, any will do.
        let mut held = Vec::new();
        loop {
            let c = Conn::connect_config(&self.config)?;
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

    fn is_valid(&self, conn: &mut Conn, idle: std::time::Duration) -> bool {
        !conn.is_closed() && (idle < std::time::Duration::from_secs(1) || conn.check_conn())
    }

    fn is_broken(&self, conn: &mut Conn) -> bool {
        conn.core.is_closed()
    }
}

pub(crate) struct Lender(dbio_core::pool::Pool<NodeManager>);

impl crate::session::Lender for Lender {
    type S = Stream;
    type Lent = SessionConn;

    fn open(config: Config, shard: Option<u16>, size: usize) -> Self {
        let pc = dbio_core::pool::PoolConfig { max_size: size, ..Default::default() };
        Lender(dbio_core::pool::Pool::new(NodeManager { config, shard }, pc))
    }

    async fn lend(&self) -> Result<SessionConn> {
        self.0.get_owned().map_err(crate::session::pool_error)
    }

    fn core(l: &mut SessionConn) -> &mut Core<Stream> {
        &mut l.core
    }

    fn close(&self) {
        self.0.close();
    }
}

/// A connection a [`Session`] lends, to one node; it goes back when
/// dropped.
pub type SessionConn = dbio_core::pool::PooledOwned<NodeManager>;

/// A session over a whole cluster, safe to share between threads and
/// cheap to clone: see [`session`](crate::session).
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
    session_api!(; blocking);
}
