//! The blocking API: [`Conn`] and its [`Cursor`], over std sockets.

use crate::config::Config;
use crate::conn::{Core, RawCursor};
use crate::error::{Error, Result};
use crate::http::Stream;
use crate::result::{
    Batched, CollectionInfo, CollectionOptions, Document, EdgeDefinition, ImportOptions, ImportStats, Meta,
    QueryOptions, TransactionOptions, ViewInfo, WriteOptions,
};
use crate::row::{BindVars, FromRow, Row};
use crate::value::FromValue;

/// An ArangoDB client on a blocking socket.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<Stream>,
}

impl Conn {
    conn_api!(; blocking);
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
    pub(crate) raw: RawCursor<'c, Stream>,
}

impl Cursor<'_> {
    cursor_api!(; blocking);
}

cursor_debug!();

/// A stream of a collection's new documents, found by polling; see
/// [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
