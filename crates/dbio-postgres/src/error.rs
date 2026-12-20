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
    /// server saying so: a method refused, a SCRAM exchange that does not verify.
    Auth(&'static str),
    /// A Kerberos login failed on the client's side: the library's
    /// message (no ticket, no such service principal).
    Kerberos(Box<str>),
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
    /// A transaction's `BEGIN` failed, so nothing may run until it is settled
    /// with a rollback.
    TxNotBegun,
    /// `COMMIT` rolled the transaction back instead, because a statement in
    /// it had failed.
    TxRolledBack,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The PostgreSQL type of the column or parameter.
    pub oid: u32,
    /// The Rust type asked for or given.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

impl Error {
    pub(crate) fn conversion(oid: u32, rust_type: &'static str, reason: &'static str) -> Self {
        Error::Conversion(Box::new(ConversionError { oid, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The SQLSTATE code, for a server error.
    pub fn code(&self) -> Option<&str> {
        self.as_db().map(|e| e.code.as_str())
    }

    /// Whether the error left the connection unusable. A server error, a
    /// conversion and a wrong parameter count leave it ready for the next
    /// statement.
    pub fn is_fatal(&self) -> bool {
        match self {
            Error::Io(_) | Error::Protocol(_) | Error::Closed => true,
            Error::Db(e) => e.severity == "FATAL" || e.severity == "PANIC",
            _ => false,
        }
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
            Error::Kerberos(m) => write!(f, "Kerberos: {m}"),
            Error::Conversion(c) => {
                write!(f, "cannot convert between {} and PostgreSQL type {}: {}", c.rust_type, c.oid, c.reason)
            }
            Error::ParamCount { expected, got } => {
                write!(f, "the statement takes {expected} parameters, {got} were given")
            }
            Error::ColumnNotFound => f.write_str("no such column"),
            Error::NoRows => f.write_str("no rows in result"),
            Error::TooManyRows => f.write_str("more than one row in result"),
            Error::Closed => f.write_str("the connection is closed"),
            Error::TxRolledBack => f.write_str("COMMIT rolled the transaction back, since a statement in it failed"),
            Error::TxNotBegun => {
                f.write_str("the transaction's BEGIN failed; roll it back before running anything else")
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

/// An ErrorResponse from the server, with every field it sent.
#[derive(Debug, Default, Clone)]
pub struct DbError {
    /// `ERROR`, `FATAL` or `PANIC`, never localized.
    pub severity: String,
    /// The SQLSTATE code. Classify errors by this, never by the message.
    pub code: String,
    /// The primary message.
    pub message: String,
    /// The detail, if any.
    pub detail: Option<String>,
    /// The hint, if any.
    pub hint: Option<String>,
    /// The cursor position in the statement, 1-based, in characters.
    pub position: Option<u32>,
    /// The context, such as a PL/pgSQL call stack.
    pub where_: Option<String>,
    /// The schema of the object concerned.
    pub schema: Option<String>,
    /// The table of the object concerned.
    pub table: Option<String>,
    /// The column of the object concerned.
    pub column: Option<String>,
    /// The data type of the object concerned.
    pub data_type: Option<String>,
    /// The constraint concerned.
    pub constraint: Option<String>,
}

impl DbError {
    pub(crate) fn parse(body: &[u8]) -> DbError {
        let mut e = DbError::default();
        let mut localized = None;
        for field in body.split(|&b| b == 0) {
            let Some((&tag, value)) = field.split_first() else { continue };
            let v = String::from_utf8_lossy(value).into_owned();
            match tag {
                b'V' => e.severity = v,
                b'S' => localized = Some(v),
                b'C' => e.code = v,
                b'M' => e.message = v,
                b'D' => e.detail = Some(v),
                b'H' => e.hint = Some(v),
                b'P' => e.position = v.parse().ok(),
                b'W' => e.where_ = Some(v),
                b's' => e.schema = Some(v),
                b't' => e.table = Some(v),
                b'c' => e.column = Some(v),
                b'd' => e.data_type = Some(v),
                b'n' => e.constraint = Some(v),
                _ => {}
            }
        }
        // Servers before 9.6 send only the localized severity.
        if e.severity.is_empty() {
            e.severity = localized.unwrap_or_default();
        }
        e
    }
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {} (SQLSTATE {})", self.severity, self.message, self.code)?;
        if let Some(d) = &self.detail {
            write!(f, ": {d}")?;
        }
        Ok(())
    }
}

impl std::error::Error for DbError {}
