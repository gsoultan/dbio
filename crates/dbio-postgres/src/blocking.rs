//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::backup::{BackupEvent, BackupState, BaseBackupOptions, Tablespace};
use crate::batch::RawBatch;
use crate::cache::Statement;
use crate::config::Config;
use crate::conn::{CancelToken, Core, Notification, RawRows, StreamState, ToStatement};
use crate::copy::RawCopyIn;
use crate::error::{DbError, Error, Result};
use crate::io::Stream;
use crate::replication::{Commit, Event, Lsn, Relation, ReplState, ReplicationOptions, SlotInfo, SystemIdentity};
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::{LoMode, TxOptions};
use crate::types::FromSql;
use crate::types::Oid;
use std::ops::{Deref, DerefMut};

/// A connection to a PostgreSQL server, over a blocking socket.
///
/// Every statement goes through the extended protocol with its parameters
/// bound on the server, never interpolated. A statement run for the first
/// time is described once and kept prepared on the server; every later run
/// is one write and one round trip, and allocates nothing. Columns of the
/// common types come back in binary.
///
/// A `Conn` is `Send`, not `Sync`: use it from one thread at a time, or take
/// connections from a [`Pool`](crate::Pool).
#[derive(Debug)]
pub struct Conn {
    pub(crate) core: Core<Stream>,
}

impl Conn {
    conn_api!(; blocking);

    /// Runs `f` in a transaction, committing if it returns `Ok` and rolling
    /// back if it returns an error or panics.
    pub fn transaction_fn<T, E: From<Error>>(
        &mut self,
        f: impl FnOnce(&mut Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let mut tx = self.transaction()?;
        let v = f(&mut tx)?;
        tx.commit()?;
        Ok(v)
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.core.close_now();
    }
}

/// The rows of a query that owns its connection: see
/// [`Conn::query_stream`].
#[derive(Debug)]
pub struct RowStream {
    conn: Conn,
    state: StreamState,
}

impl RowStream {
    row_stream_api!(; blocking);
}

/// The rows of a query, read from the socket as they are asked for.
///
/// Dropping it before the end reads and discards the rest, so the
/// connection is ready for the next statement.
pub struct Rows<'c> {
    pub(crate) raw: RawRows<'c, Stream>,
}

impl Rows<'_> {
    rows_api!(; blocking);
}

impl Drop for Rows<'_> {
    fn drop(&mut self) {
        if !self.raw.done {
            let _ = blocking!(self.raw.finish());
        }
    }
}

/// A transaction, or a savepoint inside one. It dereferences to the
/// [`Conn`], so every statement method runs inside it.
///
/// `BEGIN` is not sent when the transaction starts: it travels in front of
/// the first statement, in the same write and the same Sync, so a
/// transaction costs one round trip fewer, and one that runs nothing sends
/// nothing. A `BEGIN` the server refuses takes that statement down with it;
/// from then until the transaction is settled every statement fails with
/// [`Error::TxNotBegun`].
///
/// Dropping a transaction that was neither committed nor rolled back rolls
/// it back at once, so a pooled connection never goes back idle in a
/// transaction holding locks.
pub struct Transaction<'c> {
    conn: &'c mut Conn,
    depth: u32,
    done: bool,
}

impl Transaction<'_> {
    tx_api!(; blocking);
}

/// A large object opened in a transaction with
/// [`Transaction::lo_open`]: each call is a statement in that transaction.
pub struct LargeObject<'c> {
    conn: &'c mut Conn,
    fd: i32,
    closed: bool,
}

impl LargeObject<'_> {
    lo_api!(; blocking);
}

impl std::fmt::Debug for LargeObject<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LargeObject").field("fd", &self.fd).field("closed", &self.closed).finish()
    }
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
        if !self.done && blocking!(self.conn.core.rollback(self.depth)).is_err() {
            // Whatever state the session is in is unknown now: never reuse it.
            self.conn.core.broken = true;
        }
    }
}

/// Statements queued to be sent together, built by [`Conn::batch`].
///
/// They go out in one write under one Sync, so the server runs them as one
/// implicit transaction: all of them or, at the first error, none. Inside a
/// [`Transaction`] they are part of it. A statement the connection has not
/// seen is described when it is added.
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    err: Option<Error>,
}

impl<'c> Batch<'c> {
    batch_api!(; blocking);
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.conn.as_deref_mut() {
            c.core.batch_cancel();
        }
    }
}

/// The results of a batch, read one statement at a time in the order they
/// were queued. Dropping it reads the rest.
pub struct BatchResults<'c> {
    raw: RawBatch<'c, Stream>,
}

impl BatchResults<'_> {
    batch_results_api!(; blocking);
}

impl Drop for BatchResults<'_> {
    fn drop(&mut self) {
        if !self.raw.done && !self.raw.conn.broken {
            if let Err(e) = blocking!(self.raw.finish()) {
                if e.is_fatal() {
                    self.raw.conn.broken = true;
                }
            }
        }
    }
}

/// A `COPY ... FROM STDIN` in progress, from [`Conn::copy_in`].
///
/// The COPY statement goes out with the first chunk of data rather than on
/// its own, so a copy costs one round trip: the server ignores CopyData that
/// follows a COPY it refused. [`CopyIn::finish`] ends it and returns the
/// rows copied. Dropping it unfinished aborts the COPY with CopyFail.
pub struct CopyIn<'c> {
    raw: RawCopyIn<'c, Stream>,
}

impl CopyIn<'_> {
    copy_api!(; blocking);
}

impl Drop for CopyIn<'_> {
    fn drop(&mut self) {
        if !self.raw.done {
            blocking!(self.raw.abort());
        }
    }
}

/// A base backup being taken, from [`Conn::base_backup`].
///
/// [`next`](Self::next) yields each archive's start, its data and the
/// manifest, as the server sends them; write the data where the archive's
/// name says. Dropping it before the end closes the connection: the rest of
/// the backup is not read.
pub struct BaseBackup<'c> {
    core: &'c mut Core<Stream>,
    state: BackupState,
}

impl BaseBackup<'_> {
    backup_api!(; blocking);
}

impl std::fmt::Debug for BaseBackup<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaseBackup").field("state", &self.state).finish_non_exhaustive()
    }
}

impl Drop for BaseBackup<'_> {
    fn drop(&mut self) {
        self.state.abandon(self.core);
    }
}

/// A logical replication slot streamed through `pgoutput`, from
/// [`Conn::start_replication`]: a change data capture source.
///
/// Changes come a transaction at a time, in commit order:
/// [`Event::Begin`], each row's [`Event::Change`], then [`Event::Commit`],
/// whose [`position`](Commit::position) is what to save and
/// [`ack`](Self::ack). Until a position is acknowledged, a restart reads
/// again from the last one that was. Rows are decoded in place from the
/// read buffer: once each table has been seen, a change allocates nothing.
pub struct ReplicationStream {
    conn: Conn,
    state: ReplState,
}

impl ReplicationStream {
    replication_api!(; blocking);
}

// Keep the imports the macros use visible to the compiler as used.
#[allow(unused_imports)]
use {Commit as _, DbError as _, FromSql as _, Notification as _, Statement as _};

impl std::io::Read for LargeObject<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        LargeObject::read(self, buf).map_err(std::io::Error::other)
    }
}

impl std::io::Write for LargeObject<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        LargeObject::write(self, buf).map_err(std::io::Error::other)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl std::io::Seek for LargeObject<'_> {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        LargeObject::seek(self, pos).map_err(std::io::Error::other)
    }
}
