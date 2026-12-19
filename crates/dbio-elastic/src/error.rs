//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong.
///
/// The enum is two words, the cluster's errors boxed, so a `Result<u64>`
/// costs nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The cluster answered with a status other than 2xx. The client is
    /// still good.
    Db(Box<DbError>),
    /// The socket failed, on every node tried. The connection is closed;
    /// the client opens another for its next request.
    Io(std::io::Error),
    /// The cluster sent something the API does not allow. The connection is
    /// closed; the client opens another for its next request.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// A value could not be converted to or from its SQL type.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands. The client is still good.
    Usage(&'static str),
    /// A query that had to return a row returned none.
    NoRows,
    /// A query that had to return one row returned more.
    TooManyRows,
    /// No column has that name or index.
    ColumnNotFound,
    /// The client was closed.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The value's kind (`long`, `keyword`, ...).
    pub sql_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// A status other than 2xx, as the cluster reports it.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The HTTP status, such as 404 or 409.
    pub status: u16,
    /// The error's type, such as `index_not_found_exception`.
    pub error_type: String,
    /// Why, as the cluster says.
    pub reason: String,
    /// The first root cause, `type: reason`, where it differs from the
    /// error itself.
    pub root_cause: String,
    /// The start of the response body, for what the fields above leave out.
    pub body: String,
}

impl Error {
    pub(crate) fn conversion(sql_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { sql_type, rust_type, reason }))
    }

    /// The cluster's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The HTTP status of the cluster's error.
    pub fn status(&self) -> Option<u16> {
        self.as_db().map(|e| e.status)
    }

    /// Whether this is a 404: a missing index or document.
    pub fn is_not_found(&self) -> bool {
        self.status() == Some(404)
    }

    /// Whether this is a 409: a version conflict, or a document that is
    /// there already.
    pub fn is_conflict(&self) -> bool {
        self.status() == Some(409)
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
                write!(f, "elastic: {}", e.status)?;
                if !e.error_type.is_empty() {
                    write!(f, " {}", e.error_type)?;
                }
                if !e.reason.is_empty() {
                    write!(f, ": {}", e.reason)?;
                }
                if !e.root_cause.is_empty() {
                    write!(f, " (root cause: {})", e.root_cause)?;
                }
                if e.error_type.is_empty() && e.reason.is_empty() && !e.body.is_empty() {
                    write!(f, ": {}", e.body)?;
                }
                Ok(())
            }
            Error::Io(e) => write!(f, "elastic: I/O: {e}"),
            Error::Protocol(m) => write!(f, "elastic: protocol: {m}"),
            Error::Config(m) => write!(f, "elastic: configuration: {m}"),
            Error::Tls(m) => write!(f, "elastic: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "elastic: cannot convert {} to {}: {}", c.sql_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "elastic: {m}"),
            Error::NoRows => f.write_str("elastic: no rows"),
            Error::TooManyRows => f.write_str("elastic: more than one row"),
            Error::ColumnNotFound => f.write_str("elastic: no such column"),
            Error::Closed => f.write_str("elastic: the connection is closed"),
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
