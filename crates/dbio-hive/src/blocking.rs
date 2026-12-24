//! The blocking API: [`Conn`] and its [`Rows`], over std sockets.

use crate::config::Config;
use crate::conn::{Core, OpStatus, RawRows};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::row::{Column, FromRow, Params, Row};
use crate::value::FromValue;

/// A HiveServer2 session on a blocking socket.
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

/// A query's rows, fetched in batches as they are read.
///
/// Dropping it before the end leaves the statement to be closed in the
/// same write as the connection's next call.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, Stream>,
}

impl Rows<'_> {
    rows_api!(; blocking);
}

/// A stream of a table's rows, found by polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
