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
    /// The server answered with a status other than 2xx. The client is
    /// still good.
    Db(Box<DbError>),
    /// The socket failed. The connection is closed;
    /// the client opens another for its next request.
    Io(std::io::Error),
    /// The server sent something the API does not allow. The connection is
    /// closed; the client opens another for its next request.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// A value could not be converted to or from JSON.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands. The client is still good.
    Usage(&'static str),
    /// A query that had to return a result returned none.
    NoRows,
    /// A query that had to return one result returned more.
    TooManyRows,
    /// No property has that name, or no value that index.
    ColumnNotFound,
    /// The client was closed.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The value's kind (`number`, `string`, ...).
    pub sql_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// A status other than 2xx, as the server reports it.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The HTTP status, such as 404 or 409.
    pub status: u16,
    /// What the server says: its messages, joined by `; `.
    pub message: String,
    /// The error is a GraphQL query's, answered with status 200 and errors
    /// in its body.
    pub graphql: bool,
    /// The gRPC status code of an error from the gRPC API, such as 5 (not
    /// found) or 16 (unauthenticated); 0 for the REST API's.
    pub code: u32,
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

    /// The gRPC status code of the server's error, from the gRPC API.
    pub fn code(&self) -> Option<u32> {
        self.as_db().map(|e| e.code).filter(|&c| c != 0)
    }

    /// The HTTP status of the server's error.
    pub fn status(&self) -> Option<u16> {
        self.as_db().map(|e| e.status)
    }

    /// Whether a GraphQL query was answered with errors.
    pub fn is_graphql(&self) -> bool {
        self.as_db().is_some_and(|e| e.graphql)
    }

    /// Whether this is a 404: a missing object or class.
    pub fn is_not_found(&self) -> bool {
        self.status() == Some(404)
    }

    /// Whether this is a 422: a request Weaviate could not process, such
    /// as a class that exists already or a property of the wrong type.
    pub fn is_unprocessable(&self) -> bool {
        self.status() == Some(422)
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
            Error::Db(e) if e.graphql => write!(f, "weaviate: GraphQL: {}", e.message),
            Error::Db(e) if e.code != 0 => write!(f, "weaviate: gRPC {}: {}", e.code, e.message),
            Error::Db(e) => write!(f, "weaviate: HTTP {}: {}", e.status, e.message),
            Error::Io(e) => write!(f, "weaviate: I/O: {e}"),
            Error::Protocol(m) => write!(f, "weaviate: protocol: {m}"),
            Error::Config(m) => write!(f, "weaviate: configuration: {m}"),
            Error::Tls(m) => write!(f, "weaviate: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "weaviate: cannot convert {} to {}: {}", c.sql_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "weaviate: {m}"),
            Error::NoRows => f.write_str("weaviate: no rows"),
            Error::TooManyRows => f.write_str("weaviate: more than one row"),
            Error::ColumnNotFound => f.write_str("weaviate: no such column"),
            Error::Closed => f.write_str("weaviate: the connection is closed"),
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

/// Text the server sent, trimmed of spaces and cut to `LIMIT` bytes on a
/// character boundary.
pub(crate) fn server_text<const LIMIT: usize>(b: &[u8]) -> String {
    let s = String::from_utf8_lossy(b);
    let s = s.trim();
    if s.len() <= LIMIT {
        return s.to_owned();
    }
    let mut cut = LIMIT;
    while !s.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = String::with_capacity(cut + 3);
    out.push_str(s.get(..cut).unwrap_or_default());
    out.push('…');
    out
}
