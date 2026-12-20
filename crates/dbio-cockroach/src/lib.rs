//! CockroachDB on [`dbio_postgres`]: CockroachDB speaks PostgreSQL's
//! protocol, so connections, statements, rows, batches, COPY and pools are
//! dbio-postgres's. This crate adds what CockroachDB asks of its clients:
//!
//! - **Retried transactions**: [`execute_tx`] runs a function in a
//!   transaction inside the `cockroach_restart` savepoint, rolls back to it
//!   and runs the function again when CockroachDB answers with a retryable
//!   error (SQLSTATE `40001`), and commits with `RELEASE SAVEPOINT` and
//!   `COMMIT` in one round trip. Running
//!   again in the same transaction keeps the priority it gained, so a
//!   transaction that keeps losing wins in the end. Retries are bounded
//!   ([`Retrier::max_retries`], 50 by default) and, after the first, spread
//!   out by a jittered backoff of at most 100 ms. A commit whose outcome
//!   CockroachDB cannot tell is [`TxError::Ambiguous`]: it may have
//!   committed.
//! - **Reads in the past**: [`AsOf`] writes an `AS OF SYSTEM TIME` clause
//!   (follower reads, a time, a time ago, bounded staleness), and
//!   [`read_as_of`] runs a read-only transaction at that time.
//! - **Change data capture**: [`ChangefeedStream`] reads a sinkless
//!   changefeed (`CREATE CHANGEFEED ... WITH updated, diff, resolved`) and
//!   hands its changes on in commit order once a resolved timestamp covers
//!   them, each with the row before and after read in place as JSON, and the
//!   resolved timestamp as the position to save. Tables of several column
//!   families are put back together into one change per row; a feed that
//!   breaks is started again from the last resolved timestamp. See
//!   [`changefeed`].
//!
//! ```no_run
//! use dbio_cockroach::{Conn, TxOptions, execute_tx};
//!
//! let mut conn = Conn::connect("postgres://root@db:26257/bank?sslmode=disable")?;
//! execute_tx(&mut conn, TxOptions::default(), |tx| {
//!     tx.execute("UPDATE accounts SET balance = balance - $1 WHERE id = $2", &(100i64, 1i64))?;
//!     tx.execute("UPDATE accounts SET balance = balance + $1 WHERE id = $2", &(100i64, 2i64))?;
//!     Ok::<_, dbio_cockroach::Error>(())
//! })?;
//! # Ok::<_, Box<dyn std::error::Error>>(())
//! ```
//!
//! Once warm, a retried transaction and a read in the past allocate
//! nothing: the savepoint statements are fixed text and an `AS OF` clause
//! is written on the stack.
#![forbid(unsafe_code)]
// No panics in library code: what can fail returns an error.
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented,
        clippy::indexing_slicing
    )
)]
#![warn(missing_docs)]

#[macro_use]
mod api;
mod as_of;
mod blocking;
pub mod changefeed;
pub mod json;
#[cfg(feature = "kinetio")]
pub mod kinetio;
mod retry;

pub use as_of::AsOf;
pub use blocking::{ChangefeedStream, execute_tx, read_as_of};
pub use dbio_postgres as postgres;
pub use dbio_postgres::{
    Config, Conn, DbError, Error, IsolationLevel, Manager, Pool, PoolConfig, PooledConn, Result, Row, Rows,
    Transaction, TxOptions, pool,
};
pub use retry::{DEFAULT_MAX_RETRIES, Retrier, SqlState, TxError, is_retryable};

/// The default port of a CockroachDB node's SQL interface.
pub const DEFAULT_PORT: u16 = 26257;
