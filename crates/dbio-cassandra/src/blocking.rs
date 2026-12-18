//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::config::Config;
use crate::conn::{BatchKind, Core, RawRows};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::meta::Columns;
use crate::row::{FromRow, Params, Row};
use crate::types::FromCql;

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
