//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong.
///
/// The enum is two words, the server's errors boxed, so a `Result<i64>`
/// costs nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The server refused the request. The connection is still good.
    Db(Box<DbError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow at that point.
    /// The connection is closed, since what it holds can no longer be
    /// trusted.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// The login failed on the client's side, such as a server that asks
    /// for one when none is configured.
    Auth(&'static str),
    /// A value could not be converted to or from its CQL type.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands, such as the wrong number of
    /// parameters. Nothing was sent.
    Usage(&'static str),
    /// A query that had to return a row returned none.
    NoRows,
    /// A query that had to return one row returned more.
    TooManyRows,
    /// No column has that name or index.
    ColumnNotFound,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The CQL type (`int`, `text`, `list`, ...).
    pub cql_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// An error the server returned, with the details its code carries.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The error code, one of [`code`].
    pub code: i32,
    /// The server's message.
    pub message: String,
    /// An unavailable, timeout or failure error's consistency level.
    pub consistency: u16,
    /// The replicas that answered, or were alive.
    pub received: i32,
    /// The replicas the consistency level needed.
    pub block_for: i32,
    /// A read or write failure's count of replicas that failed.
    pub failures: i32,
    /// A read timeout's or failure's: whether the replica asked for the
    /// data answered.
    pub data_present: bool,
    /// A write timeout's or failure's kind of write: `SIMPLE`, `BATCH`,
    /// `CAS` and so on.
    pub write_type: String,
    /// An already-exists error's keyspace, or a function failure's.
    pub keyspace: String,
    /// An already-exists error's table, or a function failure's function.
    pub table: String,
    /// An unprepared error's statement id.
    pub statement_id: Vec<u8>,
}

/// The server's error codes.
pub mod code {
    #![allow(missing_docs)]
    pub const SERVER: i32 = 0x0000;
    pub const PROTOCOL: i32 = 0x000a;
    pub const CREDENTIALS: i32 = 0x0100;
    pub const UNAVAILABLE: i32 = 0x1000;
    pub const OVERLOADED: i32 = 0x1001;
    pub const BOOTSTRAPPING: i32 = 0x1002;
    pub const TRUNCATE: i32 = 0x1003;
    pub const WRITE_TIMEOUT: i32 = 0x1100;
    pub const READ_TIMEOUT: i32 = 0x1200;
    pub const READ_FAILURE: i32 = 0x1300;
    pub const FUNCTION_FAILURE: i32 = 0x1400;
    pub const WRITE_FAILURE: i32 = 0x1500;
    pub const CDC_WRITE_FAILURE: i32 = 0x1600;
    pub const CAS_WRITE_UNKNOWN: i32 = 0x1700;
    pub const SYNTAX: i32 = 0x2000;
    pub const UNAUTHORIZED: i32 = 0x2100;
    pub const INVALID: i32 = 0x2200;
    pub const CONFIG: i32 = 0x2300;
    pub const ALREADY_EXISTS: i32 = 0x2400;
    pub const UNPREPARED: i32 = 0x2500;
}

impl Error {
    pub(crate) fn conversion(cql_type: &'static str, rust_type: &'static str, reason: &'static str) -> Self {
        Error::Conversion(Box::new(ConversionError { cql_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The server's error code.
    pub fn code(&self) -> Option<i32> {
        self.as_db().map(|e| e.code)
    }

    /// Whether the error left the connection unusable. A server error, a
    /// conversion and a misuse leave it ready for the next statement.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Closed | Error::Tls(_) | Error::Auth(_))
    }

    /// Whether the server did not run the request because it could not at
    /// that moment, so that sending it again, here or to another node, may
    /// succeed: unavailable replicas, an overloaded or bootstrapping node,
    /// a timeout.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Error::Io(_))
            || matches!(
                self.code(),
                Some(
                    code::UNAVAILABLE
                        | code::OVERLOADED
                        | code::BOOTSTRAPPING
                        | code::READ_TIMEOUT
                        | code::WRITE_TIMEOUT
                )
            )
    }

    /// Whether this is a read or write timeout on the server.
    pub fn is_timeout(&self) -> bool {
        matches!(self.code(), Some(code::READ_TIMEOUT | code::WRITE_TIMEOUT))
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
            Error::Auth(m) => write!(f, "authentication: {m}"),
            Error::Conversion(c) => {
                write!(f, "cannot convert between {} and CQL {}: {}", c.rust_type, c.cql_type, c.reason)
            }
            Error::Usage(m) => write!(f, "misuse: {m}"),
            Error::NoRows => f.write_str("the query returned no rows"),
            Error::TooManyRows => f.write_str("the query returned more than one row"),
            Error::ColumnNotFound => f.write_str("no such column"),
            Error::Closed => f.write_str("the connection is closed"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cassandra error 0x{:04x}: {}", self.code, self.message)?;
        match self.code {
            code::UNAVAILABLE => write!(
                f,
                " (consistency {}, {} alive of {} required)",
                crate::Consistency::name(self.consistency),
                self.received,
                self.block_for
            ),
            code::WRITE_TIMEOUT | code::READ_TIMEOUT | code::READ_FAILURE | code::WRITE_FAILURE => write!(
                f,
                " (consistency {}, {} of {})",
                crate::Consistency::name(self.consistency),
                self.received,
                self.block_for
            ),
            _ => Ok(()),
        }
    }
}

impl std::error::Error for DbError {}
