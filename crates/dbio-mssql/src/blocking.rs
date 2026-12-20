//! The blocking API: [`Conn`] and what it lends, over std sockets.

use crate::batch::RawBatch;
use crate::bulk::BulkOptions;
use crate::cdc::{CdcOptions, CdcState, Event, Lsn};
use crate::config::Config;
use crate::conn::{Core, RawRows};
use crate::error::{Error, Result};
use crate::io::Stream;
use crate::row::{Column, FromRow, Params, Row};
use crate::tx::TxOptions;
use crate::types::FromSql;
use std::ops::{Deref, DerefMut};

/// A connection to SQL Server or Azure SQL, over a blocking socket.
///
/// A statement with parameters is prepared once, with `sp_prepexec`, and
/// cached by its SQL text and parameter types; after that it runs with
/// `sp_execute` on its handle. A statement without parameters goes as a SQL
/// batch, one round trip with nothing to prepare.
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

impl Conn {
    /// A handle that cancels, from another thread, the statement this
    /// connection runs at the time: the statement fails with
    /// [`Error::Cancelled`] and the connection stays usable.
    ///
    /// Only a connection whose traffic after the login is not encrypted
    /// can give one ([`Encrypt::Login`](crate::Encrypt::Login), the
    /// default, or [`Encrypt::Off`](crate::Encrypt::Off)), since an
    /// ATTENTION written beside a TLS stream would break it.
    pub fn cancel_token(&mut self) -> Result<CancelToken> {
        use dbio_core::connect::Connect;
        let crate::io::Wire::Plain(s) = &self.core.io.stream else {
            return Err(Error::Config("a cancel token needs a connection that is not encrypted"));
        };
        let Some(sock) = s.try_clone_tcp() else {
            return Err(Error::Config("a cancel token needs a TCP connection"));
        };
        let shared = self.core.io.cancel.get_or_insert_with(Default::default).clone();
        Ok(CancelToken { sock: std::sync::Arc::new(sock), shared })
    }
}

/// Cancels the statement a [`Conn`] runs, from any thread; made by
/// [`Conn::cancel_token`]. It outlives the connection harmlessly.
#[derive(Debug, Clone)]
pub struct CancelToken {
    sock: std::sync::Arc<std::net::TcpStream>,
    shared: std::sync::Arc<crate::io::CancelShared>,
}

impl CancelToken {
    /// Asks the server to stop the statement that runs. Returns whether
    /// one was running to stop; a statement that ends first is not
    /// touched, nor is the one after.
    pub fn cancel(&self) -> Result<bool> {
        use crate::io::{ACTIVE, ATTENDED, header};
        use crate::proto::{PKT_ATTENTION, STATUS_EOM};
        use std::io::Write;
        let pkt = header(PKT_ATTENTION, STATUS_EOM, crate::proto::HEADER, 1);
        self.shared.lock(2);
        let r = if self.shared.state() == ACTIVE {
            let r = (&*self.sock).write_all(&pkt);
            if r.is_ok() {
                self.shared.set(ATTENDED);
            }
            r.map(|()| true)
        } else {
            Ok(false)
        };
        self.shared.unlock();
        r.map_err(Error::Io)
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

/// A transaction, or a savepoint inside one. It dereferences to the
/// [`Conn`], so every statement method runs inside it.
///
/// `BEGIN TRANSACTION` is not sent when the transaction starts: it travels
/// in front of the first statement without parameters, in the same batch,
/// so a transaction costs one round trip fewer, and one that runs nothing
/// sends nothing. A first statement with parameters goes as an RPC, which
/// cannot carry it, and the `BEGIN` goes in a round trip of its own.
///
/// A statement that fails inside a transaction leaves it open, unless the
/// error is one SQL Server rolls the whole transaction back for, such as a
/// deadlock or any error under `XACT_ABORT ON`: statements are then refused
/// with [`Error::TxAborted`] until the transaction is rolled back.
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

/// A bulk load under way, from [`Conn::bulk_insert`].
pub struct BulkInsert<'c> {
    conn: &'c mut Conn,
}

impl BulkInsert<'_> {
    bulk_api!(; blocking);
}

impl Drop for BulkInsert<'_> {
    fn drop(&mut self) {
        if self.conn.core.bulk.open && blocking!(self.conn.core.bulk_abort()).is_err() {
            self.conn.core.broken = true;
        }
    }
}

/// Statements queued to go out in one request, one round trip.
///
/// Each statement runs on its own: one that fails does not stop those after
/// it, unless its error ends the request, as a deadlock does. Run the batch
/// inside a [`Transaction`] to commit them together.
pub struct Batch<'c> {
    conn: Option<&'c mut Conn>,
    err: Option<Error>,
}

impl<'c> Batch<'c> {
    batch_api!(; blocking);
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            // Never sent: forget it.
            conn.core.batch_cancel();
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
        let _ = blocking!(self.raw.finish());
    }
}

/// A change data capture stream, from [`Conn::cdc_stream`].
///
/// Changes come a transaction at a time, in commit order: each
/// [`Event::Change`] with its row before and after, read with
/// [`Row::get`](crate::Row::get), then [`Event::Commit`], whose position is
/// what to save. Once warm, a poll and its changes allocate nothing.
pub struct CdcStream {
    conn: Conn,
    state: CdcState,
}

impl CdcStream {
    cdc_api!(; blocking);
}
