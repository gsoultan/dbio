//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::cluster::{AccessMode, Routing};
use crate::config::Config;
use crate::conn::{Core, Summary, TxConfig};
use crate::error::{Error, Result};
use crate::info::RoutingTable;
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

/// A driver for a Neo4j cluster: it reads each database's routing table
/// from the routers, sends writes to the leader and spreads reads over the
/// followers, keeps idle connections to each member, and chains its
/// transactions with bookmarks so each sees the writes before it. A
/// member that does not answer leaves the table; a leader that changed
/// makes it read again.
pub struct Cluster {
    routing: Routing<Conn>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster").field("idle", &self.routing.idle.len()).finish_non_exhaustive()
    }
}

impl Cluster {
    cluster_api!(; now);

    /// Runs `f` in a write transaction on `database`'s leader (empty: the
    /// home database) and commits it. After a transient error, a leader
    /// that changed, or a member that went away, it runs `f` again in a new
    /// transaction on the member the table now names, waiting a second and
    /// then twice as long each time (with jitter), until
    /// [`Config::max_retry_time`] has passed. `f` may run more than once.
    pub fn execute_write<T, F>(&mut self, database: &str, mut f: F) -> Result<T>
    where
        F: FnMut(&mut Transaction<'_>) -> Result<T>,
    {
        cluster_retry_body!(self, AccessMode::Write, database, f, now, sleep)
    }

    /// [`Cluster::execute_write`] in a read-only transaction, on a
    /// follower when the cluster has one.
    pub fn execute_read<T, F>(&mut self, database: &str, mut f: F) -> Result<T>
    where
        F: FnMut(&mut Transaction<'_>) -> Result<T>,
    {
        cluster_retry_body!(self, AccessMode::Read, database, f, now, sleep)
    }
}

/// A stream of a label's nodes, or a type's relationships, found by
/// polling; see [`poll`](crate::poll).
#[derive(Debug)]
pub struct PollStream {
    conn: Conn,
    state: crate::poll::PollState,
}

impl PollStream {
    poll_api!(; blocking);
}
