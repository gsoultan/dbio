//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::batch::RawBatch;
use crate::binlog::{BinlogOptions, BinlogState, BinlogStatus, Event, GtidSet, PositionRef, TableMap};
use crate::cache::Statement;
use crate::config::Config;
use crate::conn::{CancelToken, Core, RawRows, ToStatement};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::TxOptions;
use crate::types::FromSql;
use std::ops::{Deref, DerefMut};

/// A connection to a MySQL or MariaDB server, over a blocking socket.
///
/// Statements with parameters are prepared once and cached by their SQL
/// text, then run with `COM_STMT_EXECUTE`, whose rows arrive in the binary
/// format; statements without parameters go as text queries, one round trip
/// with nothing to prepare.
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
        blocking!(self.raw.drain());
    }
}

/// A transaction, or a savepoint inside one. It dereferences to the
/// [`Conn`], so every statement method runs inside it.
///
/// `BEGIN` is not sent when the transaction starts: it travels in front of
/// the first statement, in the same write, so a transaction costs one round
/// trip fewer, and one that runs nothing sends nothing. MySQL runs each
/// command it is sent whatever happened to the one before, so should that
/// `BEGIN` fail, the statement behind it has run outside a transaction: the
/// statement returns [`Error::TxNotBegun`] and the connection is closed.
///
/// Unlike PostgreSQL, a statement that fails inside a MySQL transaction
/// does not abort it; a deadlock rolls the whole transaction back.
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

/// Statements queued to go out in one write. MySQL reads commands one after
/// another from the socket, so the server runs them back to back and the
/// whole batch costs one round trip.
///
/// Each statement runs on its own: one that fails does not stop those after
/// it. Run the batch inside a [`Transaction`] to commit them together.
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    begins: u8,
    err: Option<Error>,
}

impl<'c> Batch<'c> {
    batch_api!(; blocking);
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            // Never sent: forget it, and keep the BEGIN it took for later.
            conn.core.batch_cancel(self.begins);
        }
    }
}

/// The results of a sent [`Batch`], read in the order the statements were
/// added. Dropping it reads and discards whatever is left.
pub struct BatchResults<'c> {
    raw: RawBatch<'c, Stream>,
}

impl BatchResults<'_> {
    batch_results_api!(; blocking);
}

impl Drop for BatchResults<'_> {
    fn drop(&mut self) {
        while self.raw.remaining() > 0 && !self.raw.conn.broken {
            let _ = blocking!(self.raw.for_each(|_| Ok(())));
        }
    }
}

/// A binary log stream, from [`Conn::binlog_stream`]: a change data
/// capture source.
///
/// Changes come a transaction at a time, in commit order:
/// [`Event::Begin`], the tables mapped and each event's rows, then
/// [`Event::Commit`], whose [`position`](crate::binlog::Commit::position)
/// is what to save; [`gtid_set`](Self::gtid_set) is the alternative where
/// the server uses GTIDs. Rows are read in place from the event: once each
/// table is mapped, a change allocates nothing.
pub struct BinlogStream {
    conn: Conn,
    state: BinlogState,
}

impl BinlogStream {
    binlog_api!(; blocking);
}

#[allow(unused_imports)]
use {FromSql as _, Statement as _};
