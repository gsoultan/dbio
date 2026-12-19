//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::bson::{Array, Doc, Document, FromDoc, ObjectId, ToBson};
use crate::config::Config;
use crate::conn::{Core, RawCursor};
use crate::error::Result;
use crate::gridfs::{RawDownload, UploadState};
use crate::io::Stream;
use crate::options::{FindOptions, ServerInfo, TransactionOptions, UpdateOptions, UpdateResult};
use crate::watch::{ChangeEvent, ChangeStreamOptions, ResumeToken, Target, WatchState};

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

/// A transaction, from [`Conn::transaction`]: its commands go through
/// [`collection`](Self::collection) and [`run_command`](Self::run_command),
/// and are applied together at [`commit`](Self::commit). Dropped before
/// its end, it is aborted with the connection's next request; the
/// server aborts it too once it is older than its limit (60 seconds by
/// default). An error labelled
/// [`TransientTransactionError`](crate::Labels::TRANSIENT_TRANSACTION_ERROR)
/// (see [`Error::has_label`](crate::Error::has_label)) means the whole
/// transaction may be run again.
pub struct Transaction<'c> {
    conn: &'c mut Conn,
}

impl Transaction<'_> {
    tx_api!(; blocking);
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        self.conn.core.drop_txn();
    }
}

/// A GridFS bucket, from [`Conn::gridfs`].
pub struct GridFs<'c> {
    conn: &'c mut Conn,
    db: &'c str,
    bucket: &'c str,
    chunk: u32,
}

impl GridFs<'_> {
    gridfs_api!(; blocking);
}

/// A file being uploaded, from [`GridFs::open_upload`].
pub struct Upload<'c> {
    conn: &'c mut Conn,
    db: &'c str,
    bucket: &'c str,
    filename: &'c str,
    metadata: Option<&'c dyn Document>,
    st: UploadState,
}

impl Upload<'_> {
    upload_api!(; blocking);
}

/// A file being read, from [`GridFs::open_download`].
pub struct Download<'c> {
    raw: RawDownload<'c, Stream>,
}

impl Download<'_> {
    download_api!(; blocking);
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

/// A change stream, from [`Conn::watch`]: a change data capture source.
///
/// Each event is read in place from the server's reply; its resume token
/// (and the stream's, [`resume_token`](Self::resume_token)) is what to save
/// to start a new stream after it. Once warm, reading events allocates
/// nothing.
pub struct ChangeStream {
    conn: Conn,
    state: WatchState,
}

impl ChangeStream {
    watch_api!(; blocking);
}
