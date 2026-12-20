//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::cdc::{Change, PollOptions, PollState};
use crate::column::Column;
use crate::config::Config;
use crate::conn::{Core, RawRows};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::query::{ExternalTable, Progress, ServerLog};
use crate::row::{FromRow, InsertRow, Params, Row};
use crate::types::FromSql;
use std::time::{Duration, Instant};

/// A connection to ClickHouse over its native protocol, on a blocking
/// socket.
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

/// The rows of a query, read from the socket block by block.
///
/// Dropping it before the end reads and discards the rest of the reply,
/// cancelling the query if more than a few blocks are left, so the
/// connection is ready for the next statement.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, Stream>,
}

impl Rows<'_> {
    rows_api!(; blocking);
}

impl Drop for Rows<'_> {
    fn drop(&mut self) {
        blocking!(self.raw.drain());
    }
}

/// An insert under way: rows are gathered into blocks and sent, and
/// [`end`](Insert::end) finishes it.
///
/// Dropping it without `end` sends nothing more and closes the connection:
/// the protocol has no way to abandon an insert part-way, and the blocks
/// already sent stay written.
pub struct Insert<'c> {
    conn: &'c mut Conn,
    done: bool,
}

impl Insert<'_> {
    insert_api!(; blocking);
}

impl Drop for Insert<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.conn.core.close_now();
        }
    }
}

macro_rules! sleep {
    ($d:expr) => {
        std::thread::sleep($d)
    };
}

impl Conn {
    /// Turns the connection into a stream of a table's new rows, found by
    /// polling; see [`cdc`](crate::cdc).
    pub fn poll_stream(self, opts: &PollOptions) -> Result<PollStream> {
        PollStream::open(self, opts)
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
    poll_api!(; blocking; now; sleep);
}
