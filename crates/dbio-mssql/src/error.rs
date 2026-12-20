//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong.
///
/// The enum is two words, the server's error boxed, so a `Result<i64>`
/// costs nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The server refused the statement or the login. A reply can carry
    /// several errors; the first is this one, the rest are in
    /// [`DbError::more`].
    Db(Box<DbError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow at that point.
    /// The connection is closed, since what it holds can no longer be trusted.
    Protocol(&'static str),
    /// The connection string or the configuration is invalid. The string
    /// itself is never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS or the login failed on the client's side.
    Auth(&'static str),
    /// Kerberos failed on the client's side: no ticket, an unknown
    /// service principal, or no `gssapi` feature. The connection is
    /// closed.
    Kerberos(Box<str>),
    /// Always Encrypted failed on the client's side: no key store provider
    /// for a column master key, a key that does not unwrap, or a value that
    /// does not decrypt.
    Encryption(Box<str>),
    /// A value could not be converted to or from the column's type.
    Conversion(Box<ConversionError>),
    /// A column index or name that the result does not have.
    ColumnNotFound,
    /// `query_one` found no row.
    NoRows,
    /// `query_one` found more than one row.
    TooManyRows,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
    /// The server rolled back the open transaction on its own, as an error
    /// under `XACT_ABORT` or a deadlock does. Nothing of the transaction was
    /// kept, and statements are refused until it is committed (which
    /// returns this error again) or rolled back.
    TxAborted,
    /// An error earlier in a batch ended it before this statement ran.
    BatchAborted,
    /// The server sent nothing within the I/O timeout while a statement
    /// ran, so the statement was cancelled (an ATTENTION). The connection
    /// stays usable; a transaction open at the time is rolled back, and
    /// its end reports [`Error::TxAborted`].
    Timeout,
    /// A [`CancelToken`](crate::CancelToken) cancelled the statement (an
    /// ATTENTION). As with [`Error::Timeout`], the connection stays usable
    /// and a transaction open at the time is rolled back.
    Cancelled,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The TDS type code of the column, such as 0x26 for an integer.
    pub column_type: u8,
    /// The Rust type asked for or given.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

impl Error {
    pub(crate) fn conversion(column_type: u8, rust_type: &'static str, reason: &'static str) -> Self {
        Error::Conversion(Box::new(ConversionError { column_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The server's error number, such as 2627 for a duplicate key.
    pub fn number(&self) -> Option<i32> {
        self.as_db().map(|e| e.number)
    }

    /// Whether the error left the connection unusable. A server error, a
    /// conversion, a cancel and an aborted transaction leave it ready for
    /// the next statement.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Closed)
    }

    /// Whether the server ended the work for a reason that passes, so that
    /// running the whole transaction again may succeed: a deadlock, a lock
    /// or snapshot conflict, or an Azure SQL database that is busy, failing
    /// over or throttling.
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Db(e) => e.is_retryable() || e.more.iter().any(DbError::is_retryable),
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => e.fmt(f),
            Error::Io(e) => write!(f, "i/o: {e}"),
            Error::Protocol(m) => write!(f, "protocol violation: {m}"),
            Error::Config(m) => write!(f, "invalid configuration: {m}"),
            Error::Auth(m) => write!(f, "login: {m}"),
            Error::Kerberos(m) => write!(f, "login: Kerberos: {m}"),
            Error::Encryption(m) => write!(f, "Always Encrypted: {m}"),
            Error::Conversion(c) => {
                write!(f, "cannot convert between {} and TDS type 0x{:02x}: {}", c.rust_type, c.column_type, c.reason)
            }
            Error::ColumnNotFound => f.write_str("no such column"),
            Error::NoRows => f.write_str("no rows in result"),
            Error::TooManyRows => f.write_str("more than one row in result"),
            Error::Closed => f.write_str("the connection is closed"),
            Error::Timeout => f.write_str("the statement timed out and was cancelled"),
            Error::Cancelled => f.write_str("the statement was cancelled"),
            Error::BatchAborted => f.write_str("an earlier error ended the batch before this statement ran"),
            Error::TxAborted => f.write_str("the server rolled the transaction back"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Db(e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// An ERROR token from the server. Classify it by [`number`](Self::number),
/// never by the message, which the server localises.
#[derive(Debug, Default, Clone)]
pub struct DbError {
    /// The error number, such as 2627 for a duplicate key.
    pub number: i32,
    /// The state, which tells apart the causes of one error number.
    pub state: u8,
    /// The severity: 11 to 16 are the caller's errors, 17 and up the
    /// server's.
    pub class: u8,
    /// The message.
    pub message: String,
    /// The server that raised it.
    pub server: String,
    /// The procedure it was raised in, if any.
    pub procedure: String,
    /// The line of the batch or procedure.
    pub line: i32,
    /// The errors that followed this one in the same reply.
    pub more: Vec<DbError>,
}

/// Error numbers a caller commonly branches on.
pub mod number {
    /// A duplicate key in a unique constraint.
    pub const DUPLICATE_KEY: i32 = 2627;
    /// A duplicate key in a unique index.
    pub const UNIQUE_INDEX: i32 = 2601;
    /// Chosen as a deadlock victim.
    pub const DEADLOCK: i32 = 1205;
    /// Lock request time out period exceeded.
    pub const LOCK_TIMEOUT: i32 = 1222;
    /// Invalid object name.
    pub const INVALID_OBJECT: i32 = 208;
    /// Login failed.
    pub const LOGIN_FAILED: i32 = 18456;
    /// A prepared statement handle the server no longer knows.
    pub const UNKNOWN_HANDLE: i32 = 8179;
    /// A foreign key or check constraint.
    pub const CONSTRAINT: i32 = 547;
    /// Snapshot isolation update conflict.
    pub const SNAPSHOT_CONFLICT: i32 = 3960;
}

impl DbError {
    /// Whether the server ended the work for a reason that passes; see
    /// [`Error::is_retryable`].
    pub fn is_retryable(&self) -> bool {
        matches!(
            self.number,
            number::DEADLOCK
                | number::LOCK_TIMEOUT
                | number::SNAPSHOT_CONFLICT
                | 3961
                | 41301
                | 41302
                | 41305
                | 41325
                | 41839
                | 40197
                | 40501
                | 40613
                | 49918
                | 49919
                | 49920
                | 10928
                | 10929
                | 4221
        )
    }
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "error {}, severity {}, state {}", self.number, self.class, self.state)?;
        if !self.server.is_empty() {
            write!(f, ", server {}", self.server)?;
        }
        if !self.procedure.is_empty() {
            write!(f, ", procedure {}", self.procedure)?;
        }
        if self.line > 0 {
            write!(f, ", line {}", self.line)?;
        }
        write!(f, ": {}", self.message)?;
        for e in &self.more {
            write!(f, "; then: {}", e.message)?;
        }
        Ok(())
    }
}

impl std::error::Error for DbError {}
