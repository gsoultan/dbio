//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The graph service's error codes.
pub mod code {
    /// The user or password was wrong.
    pub const BAD_USERNAME_PASSWORD: i32 = -1001;
    /// The session is gone.
    pub const SESSION_INVALID: i32 = -1002;
    /// The session timed out.
    pub const SESSION_TIMEOUT: i32 = -1003;
    /// The statement does not parse.
    pub const SYNTAX_ERROR: i32 = -1004;
    /// The statement failed as it ran.
    pub const EXECUTION_ERROR: i32 = -1005;
    /// The statement was empty.
    pub const STATEMENT_EMPTY: i32 = -1006;
    /// The user may not do that.
    pub const BAD_PERMISSION: i32 = -1008;
    /// The statement is not meaningful, such as one on a space not in use.
    pub const SEMANTIC_ERROR: i32 = -1009;
    /// The server has too many connections.
    pub const TOO_MANY_CONNECTIONS: i32 = -1010;
    /// The statement ran on some partitions only.
    pub const PARTIAL_SUCCEEDED: i32 = -1011;
}

/// Everything that can go wrong.
///
/// The enum is two words, the server's errors boxed, so a `Result<i64>`
/// costs nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The server refused the statement. The connection is still good,
    /// unless the session is gone ([`DbError::is_session_lost`]).
    Db(Box<DbError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow. The
    /// connection is closed.
    Protocol(&'static str),
    /// The server answered with a Thrift exception: it did not know the
    /// call. The connection is closed.
    Application(Box<str>),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// A value could not be converted to or from its NebulaGraph type.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands. Nothing was sent.
    Usage(&'static str),
    /// A statement that had to return a row returned none.
    NoRows,
    /// A statement that had to return one row returned more.
    TooManyRows,
    /// No column has that name or index.
    ColumnNotFound,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The NebulaGraph type (`int`, `string`, `vertex`, ...).
    pub nebula_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// An error the graph service reported.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The error code, one of [`code`].
    pub code: i32,
    /// The server's message.
    pub message: String,
}

impl DbError {
    /// Whether the session is gone, so the statement never ran and the
    /// connection is closed; a new one can run it.
    pub fn is_session_lost(&self) -> bool {
        self.code == code::SESSION_INVALID || self.code == code::SESSION_TIMEOUT
    }
}

impl Error {
    pub(crate) fn conversion(nebula_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { nebula_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The server's error code, for a server error.
    pub fn code(&self) -> Option<i32> {
        self.as_db().map(|e| e.code)
    }

    /// Whether the error left the connection unusable.
    pub fn is_fatal(&self) -> bool {
        match self {
            Error::Io(_) | Error::Protocol(_) | Error::Application(_) | Error::Tls(_) | Error::Closed => true,
            Error::Db(e) => e.is_session_lost(),
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => write!(f, "nebula: {} (error {})", e.message, e.code),
            Error::Io(e) => write!(f, "nebula: I/O: {e}"),
            Error::Protocol(m) => write!(f, "nebula: protocol: {m}"),
            Error::Application(m) => write!(f, "nebula: the server refused the call: {m}"),
            Error::Config(m) => write!(f, "nebula: configuration: {m}"),
            Error::Tls(m) => write!(f, "nebula: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "nebula: cannot convert {} to {}: {}", c.nebula_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "nebula: {m}"),
            Error::NoRows => f.write_str("nebula: no rows"),
            Error::TooManyRows => f.write_str("nebula: more than one row"),
            Error::ColumnNotFound => f.write_str("nebula: no such column"),
            Error::Closed => f.write_str("nebula: the connection is closed"),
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
