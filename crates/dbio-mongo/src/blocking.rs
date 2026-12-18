//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::bson::{Array, Doc, Document, FromDoc, ToBson};
use crate::config::Config;
use crate::conn::{Core, RawCursor};
use crate::error::Result;
use crate::io::Stream;
use crate::options::{FindOptions, ServerInfo, UpdateOptions, UpdateResult};

/// A connection to MongoDB, on a blocking socket.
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

/// A collection of a database, on a borrowed connection.
pub struct Collection<'c> {
    conn: &'c mut Conn,
    db: &'c str,
    name: &'c str,
}

impl Collection<'_> {
    collection_api!(; blocking);
}

/// The documents of a query, read batch by batch.
///
/// Dropping it before the end costs nothing at once: the server's cursor
/// is killed with the connection's next request, in the same write.
pub struct Cursor<'c> {
    pub(crate) raw: RawCursor<'c, Stream>,
}

impl Cursor<'_> {
    cursor_api!(; blocking);
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        self.raw.abandon();
    }
}
