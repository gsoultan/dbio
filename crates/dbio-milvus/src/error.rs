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
    /// Milvus refused the call, in its status or with a gRPC status other
    /// than OK. The client is still good.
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
    /// A value could not be converted.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands. The client is still good.
    Usage(&'static str),
    /// The result has no field of that name.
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

/// A call Milvus refused: its error code, as Milvus 2.3 and later number
/// them, the legacy error code, and the reason. A call that failed in gRPC
/// itself has a `grpc_code` instead.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// Milvus's error code, such as 100 (collection not found).
    pub code: i32,
    /// The legacy `ErrorCode`, such as 4 (`CollectionNotExists`).
    pub error_code: i32,
    /// What the server says.
    pub reason: String,
    /// Whether Milvus says the call may work if sent again.
    pub retriable: bool,
    /// The gRPC status code, if the call failed in gRPC, such as 16
    /// (`Unauthenticated`); otherwise 0.
    pub grpc_code: u32,
}

impl DbError {
    pub(crate) fn grpc(code: u32, reason: String) -> Box<DbError> {
        Box::new(DbError { grpc_code: code, reason, ..Default::default() })
    }

    /// The gRPC status code's name, such as `Unauthenticated`.
    pub fn code_name(&self) -> &'static str {
        code_name(self.grpc_code)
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

    /// Milvus's error code, for an error in its status.
    pub fn code(&self) -> Option<i32> {
        self.as_db().filter(|e| e.grpc_code == 0).map(|e| e.code)
    }

    /// The gRPC status code, for a call that failed in gRPC.
    pub fn grpc_code(&self) -> Option<u32> {
        self.as_db().map(|e| e.grpc_code).filter(|&c| c != 0)
    }

    /// Whether this is a collection, partition, index or database that
    /// does not exist.
    pub fn is_not_found(&self) -> bool {
        self.as_db().is_some_and(|e| {
            matches!(e.code, 100 | 200 | 700 | 800) && e.grpc_code == 0
                || e.error_code == 4
                || e.error_code == 25
                || e.grpc_code == 5
        })
    }

    /// Whether the call may work if sent again: Milvus says so, or gRPC's
    /// `Unavailable`.
    pub fn is_retriable(&self) -> bool {
        self.as_db().is_some_and(|e| e.retriable || e.grpc_code == 14)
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
            Error::Db(e) if e.grpc_code != 0 => write!(f, "milvus: {}: {}", e.code_name(), e.reason),
            Error::Db(e) => write!(f, "milvus: {} (code {})", e.reason, e.code),
            Error::Io(e) => write!(f, "milvus: I/O: {e}"),
            Error::Protocol(m) => write!(f, "milvus: protocol: {m}"),
            Error::Config(m) => write!(f, "milvus: configuration: {m}"),
            Error::Tls(m) => write!(f, "milvus: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "milvus: cannot convert {} to {}: {}", c.sql_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "milvus: {m}"),
            Error::FieldNotFound => f.write_str("milvus: no such field"),
            Error::Closed => f.write_str("milvus: the connection is closed"),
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
