//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong.
///
/// The enum is two words, Druid's errors boxed, so a `Result<i64>` costs
/// nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Druid refused the request or the query failed. The client is still
    /// good.
    Db(Box<DbError>),
    /// Druid refused the credentials (HTTP 401).
    Auth,
    /// The rows ended before Druid said they were complete, as when a query
    /// fails after sending some. The connection is closed; the client opens
    /// another for its next request.
    Truncated,
    /// The socket failed. The connection is closed; the client opens
    /// another for its next request.
    Io(std::io::Error),
    /// Druid sent something the API does not allow. The connection is
    /// closed; the client opens another for its next request.
    Protocol(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// Kerberos failed on the client's side: no ticket, an unknown
    /// service principal, or no `gssapi` feature.
    Kerberos(Box<str>),
    /// A value could not be converted to or from its Druid type.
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
    /// The Druid value's kind (`BIGINT`, `VARCHAR`, ...).
    pub druid_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// A request Druid refused, or a query or task that failed, as Druid
/// reports it.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The HTTP status; 0 for a task that failed.
    pub status: u16,
    /// Druid's error code, such as `invalidInput`, or its older `error`.
    pub code: String,
    /// The category, such as `INVALID_INPUT` (Druid 28 and later).
    pub category: String,
    /// The Java class of the error, from Druid before 28.
    pub class: String,
    /// The message, trimmed to 1,000 bytes.
    pub message: String,
}

impl Error {
    pub(crate) fn conversion(druid_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { druid_type, rust_type, reason }))
    }

    /// Druid's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// Druid's error code, such as `invalidInput`, for a refused request.
    pub fn code(&self) -> Option<&str> {
        self.as_db().map(|e| e.code.as_str())
    }

    /// Whether the error closed the connection: the client opens another
    /// for its next request.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Tls(_) | Error::Truncated | Error::Closed)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => {
                f.write_str("druid: ")?;
                if e.status != 0 {
                    write!(f, "HTTP {}: ", e.status)?;
                }
                let code = if e.code.is_empty() { &e.category } else { &e.code };
                if !code.is_empty() {
                    write!(f, "{code}: ")?;
                }
                f.write_str(&e.message)
            }
            Error::Auth => f.write_str("druid: HTTP 401: Druid refused the credentials"),
            Error::Truncated => f.write_str("druid: the results were cut short"),
            Error::Io(e) => write!(f, "druid: I/O: {e}"),
            Error::Protocol(m) => write!(f, "druid: protocol: {m}"),
            Error::Config(m) => write!(f, "druid: configuration: {m}"),
            Error::Tls(m) => write!(f, "druid: TLS: {m}"),
            Error::Kerberos(m) => write!(f, "druid: Kerberos: {m}"),
            Error::Conversion(c) => {
                write!(f, "druid: cannot convert {} to {}: {}", c.druid_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "druid: {m}"),
            Error::NoRows => f.write_str("druid: no rows"),
            Error::TooManyRows => f.write_str("druid: more than one row"),
            Error::ColumnNotFound => f.write_str("druid: no such column"),
            Error::Closed => f.write_str("druid: the connection is closed"),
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
