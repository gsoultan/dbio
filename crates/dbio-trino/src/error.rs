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
    /// The query failed: Trino refused it or it failed as it ran. The
    /// client is still good.
    Db(Box<DbError>),
    /// The coordinator refused the credentials (HTTP 401).
    Auth,
    /// The coordinator answered with an HTTP error: its status and the
    /// start of its body.
    Http(u16, Box<str>),
    /// The socket failed. The connection is closed; the client opens
    /// another for its next request.
    Io(std::io::Error),
    /// The coordinator sent something the protocol does not allow. The
    /// connection is closed; the client opens another for its next
    /// request.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// Kerberos failed on the client's side: no ticket, an unknown
    /// service principal, or no `gssapi` feature.
    Kerberos(Box<str>),
    /// A value could not be converted to or from its Trino type.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands. The client is still good.
    Usage(&'static str),
    /// A statement that had to return a row returned none.
    NoRows,
    /// A statement that had to return one row returned more.
    TooManyRows,
    /// No column has that name or index.
    ColumnNotFound,
    /// The client was closed.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The Trino value's kind (`bigint`, `varchar`, ...).
    pub trino_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// A query's failure, as Trino reports it.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The coordinator's id for the query.
    pub query_id: String,
    /// The message, trimmed to 4,000 bytes.
    pub message: String,
    /// Trino's error code, such as 46 for `TABLE_NOT_FOUND`.
    pub code: i32,
    /// The error's name, such as `TABLE_NOT_FOUND`.
    pub name: String,
    /// `USER_ERROR`, `INTERNAL_ERROR`, `INSUFFICIENT_RESOURCES` or
    /// `EXTERNAL`.
    pub error_type: String,
    /// Where in the query, if Trino says: line and column, from 1.
    pub line: i32,
    /// The column of the error's place.
    pub column: i32,
}

impl Error {
    pub(crate) fn conversion(trino_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { trino_type, rust_type, reason }))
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

    /// Trino's error name, such as `TABLE_NOT_FOUND`, for a failed query.
    pub fn name(&self) -> Option<&str> {
        self.as_db().map(|e| e.name.as_str())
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
            Error::Db(e) => {
                write!(f, "trino: {}: {}", e.name, e.message)?;
                if e.line > 0 {
                    write!(f, " (line {}, column {})", e.line, e.column)?;
                }
                Ok(())
            }
            Error::Auth => f.write_str("trino: HTTP 401: the coordinator refused the credentials"),
            Error::Http(s, m) => write!(f, "trino: HTTP {s}: {m}"),
            Error::Io(e) => write!(f, "trino: I/O: {e}"),
            Error::Protocol(m) => write!(f, "trino: protocol: {m}"),
            Error::Config(m) => write!(f, "trino: configuration: {m}"),
            Error::Tls(m) => write!(f, "trino: TLS: {m}"),
            Error::Kerberos(m) => write!(f, "trino: Kerberos: {m}"),
            Error::Conversion(c) => {
                write!(f, "trino: cannot convert {} to {}: {}", c.trino_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "trino: {m}"),
            Error::NoRows => f.write_str("trino: no rows"),
            Error::TooManyRows => f.write_str("trino: more than one row"),
            Error::ColumnNotFound => f.write_str("trino: no such column"),
            Error::Closed => f.write_str("trino: the connection is closed"),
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
