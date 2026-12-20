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
    /// The server refused the statement, or it failed as it ran. The
    /// connection is still good.
    Db(Box<DbError>),
    /// The server refused the login. The connection is closed.
    Auth(Box<str>),
    /// Kerberos failed on this side: no ticket, an unknown service
    /// principal, or no `gssapi` feature. The connection is closed.
    Kerberos(Box<str>),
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
    /// A value could not be converted to or from its Hive type.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands, or the server sent what this
    /// driver does not read. The connection is still good.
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
    /// The Hive type (`BIGINT`, `STRING`, ...).
    pub hive_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// An error the server reported.
#[derive(Debug, Clone, Default)]
pub struct DbError {
    /// The SQL state, such as `42S02`, if the server gave one.
    pub sql_state: String,
    /// The server's error code, such as Hive's 10001 for a table that does
    /// not exist.
    pub code: i32,
    /// The server's message, trimmed to 4,000 bytes.
    pub message: String,
}

impl Error {
    pub(crate) fn conversion(hive_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { hive_type, rust_type, reason }))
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

    /// The SQL state, for a server error that has one.
    pub fn sql_state(&self) -> Option<&str> {
        self.as_db().map(|e| e.sql_state.as_str()).filter(|s| !s.is_empty())
    }

    /// Whether the error left the connection unusable.
    pub fn is_fatal(&self) -> bool {
        matches!(
            self,
            Error::Io(_)
                | Error::Protocol(_)
                | Error::Application(_)
                | Error::Tls(_)
                | Error::Auth(_)
                | Error::Kerberos(_)
                | Error::Closed
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => {
                f.write_str("hive: ")?;
                f.write_str(if e.message.is_empty() { "the server reported an error" } else { &e.message })?;
                if !e.sql_state.is_empty() || e.code != 0 {
                    write!(f, " (SQLSTATE {}, code {})", e.sql_state, e.code)?;
                }
                Ok(())
            }
            Error::Auth(m) if m.is_empty() => f.write_str("hive: the server refused the login"),
            Error::Auth(m) => write!(f, "hive: the server refused the login: {m}"),
            Error::Kerberos(m) => write!(f, "hive: Kerberos: {m}"),
            Error::Io(e) => write!(f, "hive: I/O: {e}"),
            Error::Protocol(m) => write!(f, "hive: protocol: {m}"),
            Error::Application(m) => write!(f, "hive: the server refused the call: {m}"),
            Error::Config(m) => write!(f, "hive: configuration: {m}"),
            Error::Tls(m) => write!(f, "hive: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "hive: cannot convert {} to {}: {}", c.hive_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "hive: {m}"),
            Error::NoRows => f.write_str("hive: no rows"),
            Error::TooManyRows => f.write_str("hive: more than one row"),
            Error::ColumnNotFound => f.write_str("hive: no such column"),
            Error::Closed => f.write_str("hive: the connection is closed"),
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

/// Text the server sent, trimmed of spaces and cut to 4,000 bytes on a
/// character boundary.
pub(crate) fn server_text(b: &[u8]) -> String {
    const LIMIT: usize = 4000;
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
