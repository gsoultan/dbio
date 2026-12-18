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
    /// The server refused the query or the login: an exception. The
    /// connection is still good.
    Db(Box<DbError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow at that point.
    /// The connection is closed, since what it holds can no longer be trusted.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// A value could not be converted to or from the column's type.
    Conversion(Box<ConversionError>),
    /// A column type the driver cannot read, such as `Variant` or
    /// `Dynamic`; cast it in the query. Its data cannot be skipped without
    /// knowing its layout, so the connection is closed.
    Unsupported(&'static str),
    /// The call does not fit the statement: parameters that do not match
    /// its placeholders, or a row that does not match an insert's columns.
    Usage(&'static str),
    /// A column index or name that the result does not have.
    ColumnNotFound,
    /// `query_one` found no row.
    NoRows,
    /// `query_one` found more than one row.
    TooManyRows,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The column's type, as the server named it (`Int64`, `String`, ...),
    /// or the parameter's.
    pub column_type: &'static str,
    /// The Rust type asked for or given.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

impl Error {
    pub(crate) fn conversion(column_type: &'static str, rust_type: &'static str, reason: &'static str) -> Self {
        Error::Conversion(Box::new(ConversionError { column_type, rust_type, reason }))
    }

    /// The server's exception, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The server's error code, such as 60 for a table that does not exist.
    pub fn code(&self) -> Option<i32> {
        self.as_db().map(|e| e.code)
    }

    /// Whether the error left the connection unusable. An exception and a
    /// conversion leave it ready for the next query.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Closed | Error::Unsupported(_) | Error::Tls(_))
    }

    /// Whether running the query again may succeed: the server was too
    /// busy, a limit on concurrent queries was hit, or a replica was
    /// unavailable.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self.code(),
            Some(
                code::TOO_MANY_SIMULTANEOUS_QUERIES
                    | code::TIMEOUT_EXCEEDED
                    | code::ALL_CONNECTION_TRIES_FAILED
                    | code::NETWORK_ERROR
                    | code::SOCKET_TIMEOUT
                    | code::TABLE_IS_READ_ONLY
            )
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
            Error::Tls(m) => write!(f, "tls: {m}"),
            Error::Conversion(c) => {
                write!(f, "cannot convert between {} and ClickHouse type {}: {}", c.rust_type, c.column_type, c.reason)
            }
            Error::Unsupported(m) => write!(f, "not supported: {m}"),
            Error::Usage(m) => write!(f, "misuse: {m}"),
            Error::ColumnNotFound => f.write_str("no such column"),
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

/// An exception the server sent. Classify it by [`code`](Self::code), not
/// by the message.
#[derive(Debug, Default, Clone)]
pub struct DbError {
    /// The error code, such as 60 for a table that does not exist.
    pub code: i32,
    /// The exception's class, such as `DB::Exception`.
    pub name: String,
    /// The message, the nested exceptions' after it.
    pub message: String,
}

/// Error codes a caller commonly branches on.
pub mod code {
    /// A table that does not exist.
    pub const UNKNOWN_TABLE: i32 = 60;
    /// The SQL does not parse.
    pub const SYNTAX_ERROR: i32 = 62;
    /// A database that does not exist.
    pub const UNKNOWN_DATABASE: i32 = 81;
    /// A column that does not exist.
    pub const UNKNOWN_IDENTIFIER: i32 = 47;
    /// A setting that does not exist.
    pub const UNKNOWN_SETTING: i32 = 115;
    /// The query ran longer than `max_execution_time`.
    pub const TIMEOUT_EXCEEDED: i32 = 159;
    /// Too many queries at once.
    pub const TOO_MANY_SIMULTANEOUS_QUERIES: i32 = 202;
    /// Every replica refused the connection.
    pub const ALL_CONNECTION_TRIES_FAILED: i32 = 279;
    /// A network error inside the cluster.
    pub const NETWORK_ERROR: i32 = 210;
    /// A socket timeout inside the cluster.
    pub const SOCKET_TIMEOUT: i32 = 209;
    /// The table is read only for now, such as a replica that lost its keeper.
    pub const TABLE_IS_READ_ONLY: i32 = 242;
    /// The query was cancelled.
    pub const QUERY_WAS_CANCELLED: i32 = 394;
    /// The user or the password is wrong.
    pub const AUTHENTICATION_FAILED: i32 = 516;
    /// A table that already exists.
    pub const TABLE_ALREADY_EXISTS: i32 = 57;
    /// A value that does not parse as its type.
    pub const CANNOT_PARSE_TEXT: i32 = 6;
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "code {}: {}", self.code, self.message.trim_end())
    }
}

impl std::error::Error for DbError {}
