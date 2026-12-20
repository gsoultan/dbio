//! What the collection calls take besides their documents, and what they
//! return.

use crate::bson::{Document, ToBson};
use crate::config::{Compressor, W};
use std::time::Duration;

/// Options of a find. `Default` is a plain find: every matching document,
/// in the server's order, in batches of the server's size.
///
/// ```
/// use dbio_mongo::{doc, FindOptions};
/// let sort = doc! { "amount": -1 };
/// let opts = FindOptions { sort: Some(&sort), limit: 10, ..Default::default() };
/// # let _ = opts;
/// ```
#[derive(Clone, Copy, Default)]
pub struct FindOptions<'a> {
    /// The fields to return, `{ "name": 1 }`, or to leave out.
    pub projection: Option<&'a dyn Document>,
    /// The order, `{ "amount": -1 }`.
    pub sort: Option<&'a dyn Document>,
    /// How many matching documents to skip.
    pub skip: u64,
    /// The most documents to return; 0 for no limit.
    pub limit: u64,
    /// How many documents each batch holds; 0 for the server's default,
    /// 101 in the first and up to 16 MiB in each after.
    pub batch_size: u32,
    /// The index to use, by its key pattern.
    pub hint: Option<&'a dyn Document>,
    /// The collation for string comparisons.
    pub collation: Option<&'a dyn Document>,
    /// How long the server may work on the query before it gives up.
    pub max_time: Option<Duration>,
    /// Whether a large sort may spill to disk.
    pub allow_disk_use: bool,
}

/// Options of an update. `Default` updates what matches and inserts
/// nothing.
#[derive(Clone, Copy, Default)]
pub struct UpdateOptions<'a> {
    /// Whether to insert a document when none matches.
    pub upsert: bool,
    /// Which array elements a `$[name]` update applies to.
    pub array_filters: Option<&'a dyn ToBson>,
    /// The index to use, by its key pattern.
    pub hint: Option<&'a dyn Document>,
    /// The collation for string comparisons.
    pub collation: Option<&'a dyn Document>,
}

/// What an update or a replace did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UpdateResult {
    /// How many documents matched the filter.
    pub matched: u64,
    /// How many of them the update changed.
    pub modified: u64,
    /// How many documents an upsert inserted: 0 or 1 per statement.
    pub upserted: u64,
}

/// What the server said of itself when the connection opened.
#[derive(Clone, Debug, Default)]
pub struct ServerInfo {
    /// The newest wire protocol version it speaks: 8 for MongoDB 4.2, 25
    /// for 8.0.
    pub max_wire_version: i32,
    /// The largest document it stores.
    pub max_bson_object_size: usize,
    /// The largest message it takes.
    pub max_message_size: usize,
    /// The most statements one write command carries.
    pub max_write_batch_size: usize,
    /// Its replica set, if it is in one.
    pub set_name: String,
    /// Whether it is a mongos router.
    pub is_mongos: bool,
    /// Whether it took writes when the connection opened.
    pub writable: bool,
    /// Whether it was a secondary of its replica set.
    pub secondary: bool,
    /// `host:port`, as connected to.
    pub address: String,
    /// How long it keeps an idle session; `None` where it has none, as a
    /// standalone server.
    pub logical_session_timeout: Option<Duration>,
    /// The wire compression agreed with it.
    pub compressor: Option<Compressor>,
}

/// Options of a transaction. `Default` takes the connection's read and
/// write concerns.
#[derive(Clone, Copy, Default, Debug)]
pub struct TransactionOptions<'a> {
    /// The read concern level of the transaction's reads, such as
    /// `snapshot` or `majority`.
    pub read_concern: Option<&'a str>,
    /// The write concern the commit waits for.
    pub write_concern: Option<&'a W>,
    /// Whether the commit waits for the journal.
    pub journal: Option<bool>,
    /// How long the commit waits for its write concern.
    pub w_timeout: Option<Duration>,
}
