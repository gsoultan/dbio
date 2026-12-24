//! The blocking API: [`Conn`], its [`Rows`] and [`Scroll`], over std
//! sockets.

use crate::config::Config;
use crate::conn::{Core, RawPit, RawRows, RawScroll};
use crate::error::{Error, Result};
use crate::http::Stream;
use crate::poll::Change;
use crate::result::{
    Bulk, BulkResult, Info, MgetResult, MultiSearch, MultiSearchResult, Refresh, SearchResult, WriteResult,
};
use crate::row::{Column, FromRow, Params, Row};
use crate::value::FromValue;

/// An Elasticsearch or OpenSearch client on a blocking socket.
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

/// A SQL query's rows, read a page at a time.
///
/// Dropping it before the end closes the query's cursor before the
/// client's next request, or when the client is closed.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, Stream>,
}

impl Rows<'_> {
    rows_api!(; blocking);
}

/// A scroll over a search's hits, a page at a time.
///
/// Dropping it before the end clears the scroll before the client's next
/// request, or when the client is closed.
pub struct Scroll<'c> {
    pub(crate) raw: RawScroll<'c, Stream>,
}

impl Scroll<'_> {
    scroll_api!(; blocking);
}

/// A point-in-time search, a page at a time.
///
/// Dropping it before the end closes the point in time before the
/// client's next request, or when the client is closed.
pub struct PitSearch<'c> {
    pub(crate) raw: RawPit<'c, Stream>,
}

impl PitSearch<'_> {
    pit_api!(; blocking);
}

/// A stream of an index's new documents, found by polling; see
/// [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
