//! The blocking API: [`Conn`] and its [`Rows`], over std sockets.

use crate::config::Config;
use crate::conn::{Core, QueryStats, RawRows};
use crate::error::{Error, Result};
use crate::http::Stream;
use crate::row::{Column, FromRow, Params, Row};
use crate::value::FromValue;

/// A Trino client on a blocking socket.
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

/// A query's rows, fetched a page at a time as they are read.
///
/// Dropping it before the end cancels the query before the client's next
/// request, or when the client is closed or dropped.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, Stream>,
}

impl Rows<'_> {
    rows_api!(; blocking);
}

impl crate::conn::Pause for Stream {
    async fn pause(d: std::time::Duration) {
        std::thread::sleep(d);
    }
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
