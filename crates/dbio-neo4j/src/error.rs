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
    /// The server refused the request with a FAILURE. The connection is
    /// still good; a transaction it was in is over.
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
    /// A value could not be converted to or from its Bolt type.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands, such as a query while another
    /// one's records are open. Nothing was sent.
    Usage(&'static str),
    /// A query that had to return a record returned none.
    NoRows,
    /// A query that had to return one record returned more.
    TooManyRows,
    /// No column has that name or index.
    ColumnNotFound,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The Bolt type (`Integer`, `String`, `Node`, ...).
    pub bolt_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// A FAILURE the server sent.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The status code, such as `Neo.ClientError.Statement.SyntaxError`.
    pub code: String,
    /// The server's message.
    pub message: String,
    /// The GQL status, such as `42001`, from Bolt 5.7 on; else empty.
    pub gql_status: String,
}

impl DbError {
    /// The code's classification: `ClientError`, `TransientError` or
    /// `DatabaseError`.
    pub fn classification(&self) -> &str {
        self.code.split('.').nth(1).unwrap_or("")
    }

    /// Whether running the transaction again may succeed: a transient
    /// error (other than a transaction the user terminated), or a cluster
    /// member that cannot take the write.
    pub fn is_retryable(&self) -> bool {
        match self.code.as_str() {
            "Neo.TransientError.Transaction.Terminated" | "Neo.TransientError.Transaction.LockClientStopped" => false,
            "Neo.ClientError.Cluster.NotALeader" | "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase" => true,
            _ => self.classification() == "TransientError",
        }
    }

    /// Whether the login was refused.
    pub fn is_security(&self) -> bool {
        self.code.starts_with("Neo.ClientError.Security.")
    }
}

impl Error {
    pub(crate) fn conversion(bolt_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { bolt_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The server's status code, for a server error.
    pub fn code(&self) -> Option<&str> {
        self.as_db().map(|e| e.code.as_str())
    }

    /// Whether running the transaction again may succeed: the server's
    /// transient errors.
    pub fn is_retryable(&self) -> bool {
        self.as_db().is_some_and(DbError::is_retryable)
    }

    /// Whether the error left the connection unusable.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Tls(_) | Error::Closed)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => write!(f, "neo4j: {}: {}", e.code, e.message),
            Error::Io(e) => write!(f, "neo4j: I/O: {e}"),
            Error::Protocol(m) => write!(f, "neo4j: protocol: {m}"),
            Error::Config(m) => write!(f, "neo4j: configuration: {m}"),
            Error::Tls(m) => write!(f, "neo4j: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "neo4j: cannot convert {} to {}: {}", c.bolt_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "neo4j: {m}"),
            Error::NoRows => f.write_str("neo4j: no records"),
            Error::TooManyRows => f.write_str("neo4j: more than one record"),
            Error::ColumnNotFound => f.write_str("neo4j: no such column"),
            Error::Closed => f.write_str("neo4j: the connection is closed"),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifications() {
        let e = |c: &str| DbError { code: c.into(), ..DbError::default() };
        assert!(e("Neo.TransientError.Transaction.DeadlockDetected").is_retryable());
        assert!(!e("Neo.TransientError.Transaction.Terminated").is_retryable());
        assert!(e("Neo.ClientError.Cluster.NotALeader").is_retryable());
        assert!(!e("Neo.ClientError.Statement.SyntaxError").is_retryable());
        assert!(e("Neo.ClientError.Security.Unauthorized").is_security());
        assert_eq!(e("Neo.DatabaseError.General.UnknownError").classification(), "DatabaseError");
        assert_eq!(e("weird").classification(), "");
    }
}
