//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::config::Config;
use crate::conn::{Core, Summary, TxConfig};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::row::{Columns, FromRow, Params, Row};
use crate::types::FromBolt;
use std::ops::{Deref, DerefMut};

macro_rules! sleep {
    ($d:expr) => {
        std::thread::sleep($d)
    };
}

/// A connection to a Neo4j or Memgraph server, on a blocking socket.
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<Stream>,
}

impl Conn {
    conn_api!(; blocking);

    /// Runs `f` in a write transaction and commits it; after a transient
    /// error (a deadlock, a leader that changed), runs it again in a new
    /// one, waiting a second and then twice as long each time (up to 8 s,
    /// with jitter), until [`Config::max_retry_time`] has passed. `f` may
    /// run more than once: keep side effects out of it.
    pub fn execute_write<T, F>(&mut self, mut f: F) -> Result<T>
    where
        F: FnMut(&mut Transaction<'_>) -> Result<T>,
    {
        retry_body!(self, false, f, now, sleep)
    }

    /// [`Conn::execute_write`] in a read-only transaction, which a cluster
    /// can serve from a follower.
    pub fn execute_read<T, F>(&mut self, mut f: F) -> Result<T>
    where
        F: FnMut(&mut Transaction<'_>) -> Result<T>,
    {
        retry_body!(self, true, f, now, sleep)
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.close_now();
    }
}

/// The records of a query, fetched batch by batch. Dropping it before the
/// end costs no round trip: the records already on their way are read and
/// let go, and the rest discarded, with the next request.
pub struct Rows<'c> {
    pub(crate) core: &'c mut Core<Stream>,
}

impl Rows<'_> {
    rows_api!(; blocking);
}

/// A transaction. It derefs to its [`Conn`]; dropped without
/// [`Transaction::commit`], it rolls back.
pub struct Transaction<'c> {
    pub(crate) conn: &'c mut Conn,
}

impl Transaction<'_> {
    tx_api!(; blocking);
}

impl Deref for Transaction<'_> {
    type Target = Conn;
    fn deref(&self) -> &Conn {
        self.conn
    }
}

impl DerefMut for Transaction<'_> {
    fn deref_mut(&mut self) -> &mut Conn {
        self.conn
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        self.conn.core.drop_tx();
    }
}
