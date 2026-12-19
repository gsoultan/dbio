//! Retried transactions and reads in the past on blocking connections.

use crate::as_of::{AsOf, StackStr};
use crate::changefeed::{
    ChangefeedOptions, Event, FeedState, Hlc, KEY_SQL, Start, TABLE_SQL, TableInfo, create_sql, first_family,
    quote_name,
};
use crate::retry::{
    RELEASE, ROLLBACK_TO, Retrier, SAVEPOINT, SqlState, TxError, backoff, is_retryable, release_failed,
};
use dbio_postgres::{Config, Error, Result, RowStream};
use dbio_postgres::{Conn, Transaction, TxOptions};

macro_rules! sleep {
    ($d:expr) => {
        std::thread::sleep($d)
    };
}

impl Retrier {
    /// Begins a transaction on `conn` and runs `f` in it, again each time it
    /// fails with a retryable error, then commits; see the crate's docs.
    /// `f` must be safe to run more than once: what it did in the database
    /// is undone before it runs again, but nothing it did elsewhere is.
    pub fn execute_tx<T, E, F>(&self, conn: &mut Conn, opts: TxOptions, mut f: F) -> Result<T, TxError<E>>
    where
        E: From<dbio_postgres::Error> + SqlState,
        F: FnMut(&mut Transaction<'_>) -> Result<T, E>,
    {
        execute_tx_body!(conn, opts, self, f, now, sleep)
    }
}

/// [`Retrier::execute_tx`] with the default retrier: up to
/// [`DEFAULT_MAX_RETRIES`](crate::DEFAULT_MAX_RETRIES) retries.
pub fn execute_tx<T, E, F>(conn: &mut Conn, opts: TxOptions, f: F) -> Result<T, TxError<E>>
where
    E: From<dbio_postgres::Error> + SqlState,
    F: FnMut(&mut Transaction<'_>) -> Result<T, E>,
{
    Retrier::default().execute_tx(conn, opts, f)
}

/// Runs `f` in a read-only transaction that reads at the time `at`. Such a
/// transaction cannot fail with a retryable error, so `f` runs once.
pub fn read_as_of<T, E, F>(conn: &mut Conn, at: AsOf, f: F) -> Result<T, E>
where
    E: From<dbio_postgres::Error>,
    F: FnOnce(&mut Transaction<'_>) -> Result<T, E>,
{
    read_as_of_body!(conn, at, f, now)
}

/// A CockroachDB changefeed read as a stream of changes in commit order: see
/// [`changefeed`](crate::changefeed).
#[derive(Debug)]
pub struct ChangefeedStream {
    rows: Option<dbio_postgres::RowStream>,
    state: FeedState,
    config: dbio_postgres::Config,
    opts: ChangefeedOptions,
    last_recv: std::time::Instant,
}

impl ChangefeedStream {
    changefeed_api!(; now);
}
