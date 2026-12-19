//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::config::Config;
use crate::conn::{Core, RawRows};
use crate::error::{BatchError, Error, Result};
use crate::io::Stream;
use crate::logminer::{
    ADD_FIRST_SQL, ADD_MORE_SQL, COLS_SQL, Charsets, ColumnMeta, END_SQL, Event, KEY_SQL, LOGS_SQL, LogMinerOptions,
    MineState, MinedRow, SESSION_SQL, START_SQL, Start, TableMeta, contents_sql,
};
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::TxOptions;
use crate::types::{FromSql, RefCursor};
use std::ops::{Deref, DerefMut};

/// A connection to Oracle Database, over a blocking socket.
///
/// A statement is parsed once and its cursor cached by its SQL text and the
/// types of its parameters; after that it runs again on its cursor, a query
/// with its first rows in the same round trip.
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
/// Dropping it before the end reads and discards the rest of the reply, so
/// the connection is ready for the next statement.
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

/// A LOB that [`Conn::lob`] found, read and written in pieces through its
/// locator: a call a piece, so a LOB larger than memory streams.
pub struct Lob<'c> {
    core: &'c mut Core<Stream>,
}

impl Lob<'_> {
    lob_api!(; blocking);
}

/// A transaction, or a savepoint inside one. It dereferences to the
/// [`Conn`], so every statement method runs inside it.
///
/// Oracle starts a transaction with its first change, so starting one
/// sends nothing: statements inside it simply do not commit on their own,
/// as they do outside one. A savepoint is `SAVEPOINT`.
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

/// Committed changes read from the redo log with LogMiner: see
/// [`logminer`](crate::logminer).
#[derive(Debug)]
pub struct LogMinerStream {
    conn: Conn,
    state: MineState,
    opts: LogMinerOptions,
    contents: String,
    pdb_mode: bool,
    logs: String,
    log_ends: Vec<usize>,
    /// The statement that writes out the redo before a window; empty
    /// without a flush table.
    flush: String,
}

impl LogMinerStream {
    logminer_api!(; now);
}

impl Conn {
    /// Turns the connection into a [`LogMinerStream`] that reads committed
    /// changes from the redo log: see [`logminer`](crate::logminer).
    pub fn logminer_stream(self, opts: &LogMinerOptions) -> Result<LogMinerStream> {
        LogMinerStream::open(self, opts)
    }
}
