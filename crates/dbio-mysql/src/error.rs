//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong.
///
/// The enum is two words, the server's error boxed, so a `Result<i64>`
/// costs nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The server refused the statement or the login.
    Db(Box<DbError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow at that point.
    /// The connection is closed, since what it holds can no longer be trusted.
    Protocol(&'static str),
    /// The connection string or the configuration is invalid. The string
    /// itself is never quoted, since it can hold a password.
    Config(&'static str),
    /// Authentication failed on the client's side, before or without the
    /// server saying so: a plugin refused or unknown, a key not asked for.
    Auth(&'static str),
    /// A value could not be converted to or from the column's type.
    Conversion(Box<ConversionError>),
    /// The statement needs a different number of parameters than were given.
    ParamCount {
        /// Parameters the statement declares.
        expected: usize,
        /// Parameters given.
        got: usize,
    },
    /// A column index or name that the result does not have.
    ColumnNotFound,
    /// `query_one` found no row.
    NoRows,
    /// `query_one` found more than one row.
    TooManyRows,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
    /// A transaction's `BEGIN` failed. The statement sent with it ran
    /// outside the transaction, and the connection was closed.
    TxNotBegun,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The MySQL type of the column, as its protocol code.
    pub column_type: u8,
    /// The Rust type asked for or given.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

impl Error {
    pub(crate) fn conversion(column_type: u8, rust_type: &'static str, reason: &'static str) -> Self {
        Error::Conversion(Box::new(ConversionError { column_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The server's error number, such as 1062 for a duplicate key.
    pub fn code(&self) -> Option<u16> {
        self.as_db().map(|e| e.code)
    }

    /// Whether the error left the connection unusable. A server error, a
    /// conversion and a wrong parameter count leave it ready for the next
    /// statement.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Closed | Error::TxNotBegun)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => e.fmt(f),
            Error::Io(e) => write!(f, "i/o: {e}"),
            Error::Protocol(m) => write!(f, "protocol violation: {m}"),
            Error::Config(m) => write!(f, "invalid configuration: {m}"),
            Error::Auth(m) => write!(f, "authentication: {m}"),
            Error::Conversion(c) => {
                write!(f, "cannot convert between {} and MySQL type {}: {}", c.rust_type, c.column_type, c.reason)
            }
            Error::ParamCount { expected, got } => {
                write!(f, "the statement takes {expected} parameters, {got} were given")
            }
            Error::ColumnNotFound => f.write_str("no such column"),
            Error::NoRows => f.write_str("no rows in result"),
            Error::TooManyRows => f.write_str("more than one row in result"),
            Error::Closed => f.write_str("the connection is closed"),
            Error::TxNotBegun => {
                f.write_str("the transaction's BEGIN failed, so the statement sent with it ran outside a transaction")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Db(e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// An ERR packet from the server.
#[derive(Debug, Default, Clone)]
pub struct DbError {
    /// The error number, such as 1062 (`ER_DUP_ENTRY`). Classify errors by
    /// this or by the SQLSTATE, never by the message.
    pub code: u16,
    /// The SQLSTATE.
    pub state: String,
    /// The message.
    pub message: String,
}

impl DbError {
    /// Parses an ERR packet's payload, the 0xff header included.
    pub(crate) fn parse(p: &[u8]) -> DbError {
        let code = match p.get(1..3) {
            Some(&[a, b]) => u16::from_le_bytes([a, b]),
            _ => 0,
        };
        let rest = p.get(3..).unwrap_or_default();
        let (state, msg) = match rest.split_first() {
            Some((b'#', r)) if r.len() >= 5 => r.split_at(5),
            _ => (&b"HY000"[..], rest),
        };
        DbError {
            code,
            state: String::from_utf8_lossy(state).into_owned(),
            message: String::from_utf8_lossy(msg).into_owned(),
        }
    }
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ERROR {} ({}): {}", self.code, self.state, self.message)
    }
}

impl std::error::Error for DbError {}
