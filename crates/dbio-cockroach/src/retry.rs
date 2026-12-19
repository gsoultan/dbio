//! The retry loop's parts that do not depend on the front end.

use std::fmt;
use std::time::Duration;

/// How many times a [`Retrier`] runs a transaction's function again after a
/// retryable error, unless told otherwise.
pub const DEFAULT_MAX_RETRIES: u32 = 50;

/// The savepoint CockroachDB gives retries to.
pub(crate) const SAVEPOINT: &str = "SAVEPOINT cockroach_restart";
/// Where CockroachDB commits, and the `COMMIT` that ends the transaction,
/// in one round trip. If the release fails, the `COMMIT` is skipped and the
/// transaction stays open for a rollback to the savepoint.
pub(crate) const RELEASE: &str = "RELEASE SAVEPOINT cockroach_restart; COMMIT";
/// Undoes everything since the savepoint, keeping the transaction.
pub(crate) const ROLLBACK_TO: &str = "ROLLBACK TO SAVEPOINT cockroach_restart";

/// The longest wait before a retry.
const MAX_BACKOFF: Duration = Duration::from_millis(100);

/// An error's SQLSTATE, which is how a retryable error is told apart.
/// Implemented for [`dbio_postgres::Error`]; implement it for the error type
/// a transaction's function returns, so its database errors can be read.
pub trait SqlState {
    /// The SQLSTATE of a server error, or `None` for any other error.
    fn sql_state(&self) -> Option<&str>;
}

impl SqlState for dbio_postgres::Error {
    #[inline]
    fn sql_state(&self) -> Option<&str> {
        self.code()
    }
}

/// Whether CockroachDB asks for the transaction to be run again:
/// SQLSTATE `40001`, `serialization_failure`.
#[inline]
pub fn is_retryable<E: SqlState + ?Sized>(e: &E) -> bool {
    e.sql_state() == Some("40001")
}

/// How a retried transaction failed.
#[derive(Debug)]
pub enum TxError<E> {
    /// The function's own error, or the database's, that is not retryable.
    /// The transaction was rolled back.
    Failed(E),
    /// The transaction still failed with a retryable error after `retries`
    /// retries. It was rolled back.
    RetryLimit {
        /// How many times the function ran again.
        retries: u32,
        /// The last retryable error.
        last: E,
    },
    /// The commit's outcome is unknown: CockroachDB said so (SQLSTATE
    /// `40003`), or the connection failed while it committed. The
    /// transaction may or may not have committed; running it again could
    /// apply it twice unless it is idempotent.
    Ambiguous(E),
}

impl<E> TxError<E> {
    /// The error inside, whichever way the transaction failed.
    pub fn into_inner(self) -> E {
        match self {
            TxError::Failed(e) | TxError::RetryLimit { last: e, .. } | TxError::Ambiguous(e) => e,
        }
    }

    /// The error inside, whichever way the transaction failed.
    pub fn inner(&self) -> &E {
        match self {
            TxError::Failed(e) | TxError::RetryLimit { last: e, .. } | TxError::Ambiguous(e) => e,
        }
    }
}

impl<E> From<E> for TxError<E> {
    #[inline]
    fn from(e: E) -> Self {
        TxError::Failed(e)
    }
}

impl<E: fmt::Display> fmt::Display for TxError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TxError::Failed(e) => e.fmt(f),
            TxError::RetryLimit { retries, last } => {
                write!(f, "cockroach: the transaction failed after {retries} retries: {last}")
            }
            TxError::Ambiguous(e) => write!(f, "cockroach: the transaction may or may not have committed: {e}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for TxError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.inner())
    }
}

/// Runs transactions with retries; [`execute_tx`](crate::execute_tx) is the
/// default one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retrier {
    /// The most times the function runs again after a retryable error.
    /// There is always a bound, so a transaction that can never win ends.
    pub max_retries: u32,
}

impl Default for Retrier {
    fn default() -> Self {
        Retrier { max_retries: DEFAULT_MAX_RETRIES }
    }
}

impl Retrier {
    /// A retrier with at most `max_retries` retries.
    pub const fn new(max_retries: u32) -> Self {
        Retrier { max_retries }
    }
}

/// What a commit's failure means: retryable, ambiguous or plain.
pub(crate) fn release_failed<E: From<dbio_postgres::Error>>(e: dbio_postgres::Error) -> Result<E, TxError<E>> {
    if is_retryable(&e) {
        return Ok(E::from(e));
    }
    let ambiguous = match &e {
        dbio_postgres::Error::Db(d) => d.code == "40003",
        dbio_postgres::Error::Io(_) | dbio_postgres::Error::Protocol(_) | dbio_postgres::Error::Closed => true,
        _ => false,
    };
    Err(if ambiguous { TxError::Ambiguous(E::from(e)) } else { TxError::Failed(E::from(e)) })
}

/// The wait before the retry that follows `retries` others: none for the
/// first, then doubling from 2 ms to [`MAX_BACKOFF`], with jitter between
/// half and one and a half times that, so transactions that keep meeting
/// spread out.
pub(crate) fn backoff(retries: u32) -> Option<Duration> {
    if retries == 0 {
        return None;
    }
    let d = if retries < 8 { MAX_BACKOFF.min(Duration::from_millis(1 << retries)) } else { MAX_BACKOFF };
    let nanos = d.as_nanos() as u64;
    Some(Duration::from_nanos(nanos / 2 + jitter(retries) % nanos.max(1)))
}

/// A random number for jitter, from the clock: no system call beyond what
/// reading the time costs, no state.
fn jitter(salt: u32) -> u64 {
    let t =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0);
    // splitmix64
    let mut z = t ^ (u64::from(salt) << 32) ^ 0x9e37_79b9_7f4a_7c15;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_to_its_bound() {
        assert_eq!(backoff(0), None);
        for r in 1..100 {
            let d = backoff(r).unwrap();
            let base = if r < 8 { MAX_BACKOFF.min(Duration::from_millis(1 << r)) } else { MAX_BACKOFF };
            assert!(d >= base / 2 && d < base * 3 / 2, "{r}: {d:?}");
        }
    }

    #[test]
    fn errors_say_what_happened() {
        let e: TxError<dbio_postgres::Error> = TxError::RetryLimit { retries: 3, last: dbio_postgres::Error::Closed };
        assert!(e.to_string().contains("after 3 retries"), "{e}");
        assert!(matches!(e.into_inner(), dbio_postgres::Error::Closed));
        let r = release_failed::<dbio_postgres::Error>(dbio_postgres::Error::Closed);
        assert!(matches!(r, Err(TxError::Ambiguous(_))));
        let r = release_failed::<dbio_postgres::Error>(dbio_postgres::Error::NoRows);
        assert!(matches!(r, Err(TxError::Failed(_))));
        assert!(!is_retryable(&dbio_postgres::Error::Closed));
    }
}
