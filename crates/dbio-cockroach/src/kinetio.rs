//! The async API on the kinetio runtime: dbio-postgres's kinetio
//! connections, with retried transactions and reads in the past.

use crate::as_of::{AsOf, StackStr};
use crate::retry::{
    RELEASE, ROLLBACK_TO, Retrier, SAVEPOINT, SqlState, TxError, backoff, is_retryable, release_failed,
};
use dbio_postgres::TxOptions;
pub use dbio_postgres::kinetio::{
    Batch, BatchResults, Conn, CopyIn, Manager, Pool, PooledConn, Rows, Transaction, pool,
};

macro_rules! sleep {
    ($d:expr) => {
        ::kinetio::time::sleep($d).await
    };
}

impl Retrier {
    /// [`Retrier::execute_tx`] on a kinetio connection. The waits between
    /// retries are kinetio timers, so the core runs other tasks meanwhile.
    pub async fn execute_tx_async<T, E, F>(&self, conn: &mut Conn, opts: TxOptions, mut f: F) -> Result<T, TxError<E>>
    where
        E: From<dbio_postgres::Error> + SqlState,
        F: AsyncFnMut(&mut Transaction<'_>) -> Result<T, E>,
    {
        execute_tx_body!(conn, opts, self, f, awaiting, sleep)
    }
}

/// [`crate::execute_tx`] on a kinetio connection.
pub async fn execute_tx<T, E, F>(conn: &mut Conn, opts: TxOptions, f: F) -> Result<T, TxError<E>>
where
    E: From<dbio_postgres::Error> + SqlState,
    F: AsyncFnMut(&mut Transaction<'_>) -> Result<T, E>,
{
    Retrier::default().execute_tx_async(conn, opts, f).await
}

/// [`crate::read_as_of`] on a kinetio connection.
pub async fn read_as_of<T, E, F>(conn: &mut Conn, at: AsOf, f: F) -> Result<T, E>
where
    E: From<dbio_postgres::Error>,
    F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T, E>,
{
    read_as_of_body!(conn, at, f, awaiting)
}
