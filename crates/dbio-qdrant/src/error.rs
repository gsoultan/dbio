//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong.
///
/// The enum is two words, the server's errors boxed, so a `Result<u64>`
/// costs nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The server answered the call with a gRPC status other than OK. The
    /// client is still good.
    Db(Box<DbError>),
    /// The socket failed. The connection is closed;
    /// the client opens another for its next request.
    Io(std::io::Error),
    /// The server sent something HTTP/2, gRPC or protobuf does not allow. The connection is
    /// closed; the client opens another for its next request.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// A payload value could not be converted.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands. The client is still good.
    Usage(&'static str),
    /// The payload has no field of that name.
    FieldNotFound,
    /// The client was closed.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The value's kind (`integer`, `string`, ...).
    pub sql_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// A gRPC status other than OK, as the server reports it.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The gRPC status code, such as 5 (`NotFound`) or 3
    /// (`InvalidArgument`).
    pub code: u32,
    /// What the server says.
    pub message: String,
}

impl DbError {
    /// The status code's name, such as `NotFound`.
    pub fn code_name(&self) -> &'static str {
        code_name(self.code)
    }
}

/// A gRPC status code's name.
pub fn code_name(code: u32) -> &'static str {
    const NAMES: [&str; 17] = [
        "OK",
        "Cancelled",
        "Unknown",
        "InvalidArgument",
        "DeadlineExceeded",
        "NotFound",
        "AlreadyExists",
        "PermissionDenied",
        "ResourceExhausted",
        "FailedPrecondition",
        "Aborted",
        "OutOfRange",
        "Unimplemented",
        "Internal",
        "Unavailable",
        "DataLoss",
        "Unauthenticated",
    ];
    NAMES.get(code as usize).copied().unwrap_or("Unknown")
}

impl Error {
    pub(crate) fn conversion(sql_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { sql_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The gRPC status code of the server's error.
    pub fn code(&self) -> Option<u32> {
        self.as_db().map(|e| e.code)
    }

    /// Whether this is `NotFound`: a missing collection.
    pub fn is_not_found(&self) -> bool {
        self.code() == Some(5)
    }

    /// Whether this is `AlreadyExists`, such as a collection created twice.
    pub fn is_already_exists(&self) -> bool {
        self.code() == Some(6)
    }

    /// Whether this is `InvalidArgument`: a request Qdrant refused, such as
    /// a vector of the wrong size.
    pub fn is_invalid_argument(&self) -> bool {
        self.code() == Some(3)
    }

    /// Whether this is `Unavailable`: sending the call again later may
    /// work.
    pub fn is_unavailable(&self) -> bool {
        self.code() == Some(14)
    }

    /// Whether the error closed the connection: the client opens another
    /// for its next request.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Tls(_) | Error::Closed)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => write!(f, "qdrant: {}: {}", e.code_name(), e.message),
            Error::Io(e) => write!(f, "qdrant: I/O: {e}"),
            Error::Protocol(m) => write!(f, "qdrant: protocol: {m}"),
            Error::Config(m) => write!(f, "qdrant: configuration: {m}"),
            Error::Tls(m) => write!(f, "qdrant: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "qdrant: cannot convert {} to {}: {}", c.sql_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "qdrant: {m}"),
            Error::FieldNotFound => f.write_str("qdrant: no such payload field"),
            Error::Closed => f.write_str("qdrant: the connection is closed"),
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
