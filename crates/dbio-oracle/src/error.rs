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
    /// The server refused the statement or the logon: an `ORA-` error.
    Db(Box<DbError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow at that point.
    /// The connection is closed, since what it holds can no longer be trusted.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS or the logon failed on the client's side, or the server asked
    /// for something the driver does not offer.
    Auth(&'static str),
    /// Kerberos failed on the client's side: no ticket, an unknown
    /// service principal, or no `gssapi` feature. The connection is
    /// closed.
    Kerberos(Box<str>),
    /// A value could not be converted to or from the column's type.
    Conversion(Box<ConversionError>),
    /// A column the driver cannot read, such as an object type or a nested
    /// cursor; convert it in the query.
    Unsupported(&'static str),
    /// A column index or name that the result does not have.
    ColumnNotFound,
    /// `query_one` found no row.
    NoRows,
    /// `query_one` found more than one row.
    TooManyRows,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
    /// A [`RefCursor`](crate::RefCursor) the connection has moved past: one
    /// from before its last statement, or one already opened.
    CursorGone,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The Oracle type code of the column, such as 2 for `NUMBER`.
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

    /// The `ORA-` number of the server's error, such as 1 for a unique
    /// constraint violated.
    pub fn code(&self) -> Option<u32> {
        self.as_db().map(|e| e.code)
    }

    /// Whether the error left the connection unusable. A server error and a
    /// conversion leave it ready for the next statement.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Closed)
    }

    /// Whether the server ended the work for a reason that passes, so that
    /// running the whole transaction again may succeed: a deadlock, a busy
    /// resource or a serialization failure.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self.code(),
            Some(code::DEADLOCK | code::RESOURCE_BUSY | code::CANNOT_SERIALIZE | code::SNAPSHOT_TOO_OLD)
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => e.fmt(f),
            Error::Io(e) => write!(f, "i/o: {e}"),
            Error::Protocol(m) => write!(f, "protocol violation: {m}"),
            Error::Config(m) => write!(f, "invalid configuration: {m}"),
            Error::Auth(m) => write!(f, "logon: {m}"),
            Error::Kerberos(m) => write!(f, "Kerberos: {m}"),
            Error::Conversion(c) => {
                write!(f, "cannot convert between {} and Oracle type {}: {}", c.rust_type, c.column_type, c.reason)
            }
            Error::Unsupported(m) => write!(f, "not supported: {m}"),
            Error::ColumnNotFound => f.write_str("no such column"),
            Error::CursorGone => f.write_str("the REF CURSOR is from an earlier statement, or already opened"),
            Error::NoRows => f.write_str("no rows in result"),
            Error::TooManyRows => f.write_str("more than one row in result"),
            Error::Closed => f.write_str("the connection is closed"),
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

/// An error the server reported. Classify it by [`code`](Self::code), never
/// by the message, which the server localises.
#[derive(Debug, Default, Clone)]
pub struct DbError {
    /// The `ORA-` number, such as 942 for a table that does not exist.
    pub code: u32,
    /// The message, `ORA-00942: table or view does not exist` and so on.
    pub message: String,
    /// Where in the statement parsing failed, if it did.
    pub position: u32,
}

/// A row of an array DML that failed, from
/// [`Conn::execute_many_with_errors`](crate::Conn::execute_many_with_errors).
#[derive(Debug, Default, Clone)]
pub struct BatchError {
    /// The row's place in the rows given, from 0.
    pub row: usize,
    /// Why it failed. Its position is 0.
    pub error: DbError,
}

/// `ORA-` numbers a caller commonly branches on.
pub mod code {
    /// Unique constraint violated.
    pub const UNIQUE_VIOLATION: u32 = 1;
    /// Resource busy and acquire with NOWAIT specified or timeout expired.
    pub const RESOURCE_BUSY: u32 = 54;
    /// Deadlock detected while waiting for resource.
    pub const DEADLOCK: u32 = 60;
    /// Table or view does not exist.
    pub const TABLE_NOT_FOUND: u32 = 942;
    /// Invalid username/password; logon denied.
    pub const INVALID_LOGON: u32 = 1017;
    /// User requested cancel of current operation.
    pub const USER_CANCEL: u32 = 1013;
    /// Integrity constraint violated: parent key not found.
    pub const PARENT_KEY_NOT_FOUND: u32 = 2291;
    /// Integrity constraint violated: child record found.
    pub const CHILD_RECORD_FOUND: u32 = 2292;
    /// Cannot insert NULL.
    pub const CANNOT_INSERT_NULL: u32 = 1400;
    /// Snapshot too old.
    pub const SNAPSHOT_TOO_OLD: u32 = 1555;
    /// Can't serialize access for this transaction.
    pub const CANNOT_SERIALIZE: u32 = 8177;
    /// The listener does not know of the service requested.
    pub const UNKNOWN_SERVICE: u32 = 12514;
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = self.message.trim_end();
        if msg.starts_with("ORA-") { f.write_str(msg) } else { write!(f, "ORA-{:05}: {msg}", self.code) }
    }
}

impl std::error::Error for DbError {}
