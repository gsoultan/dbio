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
use crate::types::FromCql;
use crate::types::List;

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
