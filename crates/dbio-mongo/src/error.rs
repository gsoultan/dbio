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
    /// The server refused the command: `ok: 0`. The connection is still
    /// good.
    Db(Box<DbError>),
    /// A write the server refused part of: what was written before stays
    /// written. The connection is still good.
    Write(Box<WriteError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow at that point.
    /// The connection is closed, since what it holds can no longer be trusted.
    Protocol(&'static str),
    /// A document that is not well-formed BSON.
    Bson(&'static str),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// The login failed on the client's side, such as a server whose proof
    /// is wrong.
    Auth(&'static str),
    /// A Kerberos login failed on the client's side: the library's
    /// message (no ticket, no such service principal).
    Kerberos(Box<str>),
    /// A KMS provider (AWS, Azure, GCP) refused to wrap or unwrap a data
    /// key: its HTTP status and message.
    Kms(Box<str>),
    /// A value could not be converted to or from BSON.
    Conversion(Box<ConversionError>),
    /// What the server or the call asks for is something the driver does
    /// not do.
    Unsupported(&'static str),
    /// The call cannot be made as it stands: a document key holding a NUL,
    /// an integer too large for BSON, a document larger than the server
    /// takes. Nothing was sent.
    Usage(&'static str),
    /// The connection was closed, by this side or after an earlier error.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The BSON type (`int`, `string`, ...), or `missing` for a field the
    /// document lacks.
    pub bson_type: &'static str,
    /// The Rust type asked for.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

impl Error {
    pub(crate) fn conversion(bson_type: &'static str, rust_type: &'static str, reason: &'static str) -> Self {
        Error::Conversion(Box::new(ConversionError { bson_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_db(&self) -> Option<&DbError> {
        match self {
            Error::Db(e) => Some(e),
            _ => None,
        }
    }

    /// The server's error code: a command's, or a write's.
    pub fn code(&self) -> Option<i32> {
        match self {
            Error::Db(e) => Some(e.code),
            Error::Write(e) => Some(e.code),
            _ => None,
        }
    }

    /// Whether this is a duplicate key, error 11000.
    pub fn is_duplicate_key(&self) -> bool {
        self.code() == Some(code::DUPLICATE_KEY)
    }

    /// The server's labels on the error; none for an error of the client
    /// or the network.
    pub fn labels(&self) -> Labels {
        match self {
            Error::Db(e) => e.labels,
            Error::Write(e) => e.labels,
            _ => Labels::default(),
        }
    }

    /// Whether the error has the label `name`, such as
    /// [`Labels::TRANSIENT_TRANSACTION_ERROR`]. A network error in a
    /// transaction has that one too: the connection is gone, and the
    /// transaction with it, so it is run again from the start.
    pub fn has_label(&self, name: &str) -> bool {
        self.labels().has(name)
            || (name == Labels::TRANSIENT_TRANSACTION_ERROR && matches!(self, Error::Io(_) | Error::Closed))
    }

    /// Whether the error left the connection unusable. A server error, a
    /// write error and a conversion leave it ready for the next command.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Closed | Error::Tls(_))
    }

    /// Whether running the command again, on a new connection to the
    /// current primary, may succeed: the server stepped down, is shutting
    /// down, or the network failed.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Error::Io(_))
            || matches!(
                self.code(),
                Some(
                    code::NOT_WRITABLE_PRIMARY
                        | code::NOT_PRIMARY_NO_SECONDARY_OK
                        | code::NOT_PRIMARY_OR_SECONDARY
                        | code::PRIMARY_STEPPED_DOWN
                        | code::SHUTDOWN_IN_PROGRESS
                        | code::INTERRUPTED_AT_SHUTDOWN
                        | code::INTERRUPTED_DUE_TO_REPL_STATE_CHANGE
                        | code::HOST_NOT_FOUND
                        | code::HOST_UNREACHABLE
                        | code::NETWORK_TIMEOUT
                        | code::SOCKET_EXCEPTION
                        | code::EXCEEDED_TIME_LIMIT
                )
            )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => e.fmt(f),
            Error::Write(e) => e.fmt(f),
            Error::Io(e) => write!(f, "i/o: {e}"),
            Error::Protocol(m) => write!(f, "protocol violation: {m}"),
            Error::Bson(m) => write!(f, "malformed BSON: {m}"),
            Error::Config(m) => write!(f, "invalid configuration: {m}"),
            Error::Tls(m) => write!(f, "tls: {m}"),
            Error::Auth(m) => write!(f, "authentication: {m}"),
            Error::Kerberos(m) => write!(f, "Kerberos: {m}"),
            Error::Kms(m) => write!(f, "KMS: {m}"),
            Error::Conversion(c) => {
                write!(f, "cannot convert between {} and BSON {}: {}", c.rust_type, c.bson_type, c.reason)
            }
            Error::Unsupported(m) => write!(f, "not supported: {m}"),
            Error::Usage(m) => write!(f, "misuse: {m}"),
            Error::Closed => f.write_str("the connection is closed"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Db(e) => Some(&**e),
            Error::Write(e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// The labels a server puts on an error, which say what to do about it.
/// A set of flags: copying it costs nothing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Labels(u8);

impl Labels {
    /// The transaction failed in a way that running it again from its
    /// start may get past.
    pub const TRANSIENT_TRANSACTION_ERROR: &'static str = "TransientTransactionError";
    /// Whether the commit took is unknown: commit again.
    pub const UNKNOWN_TRANSACTION_COMMIT_RESULT: &'static str = "UnknownTransactionCommitResult";
    /// The write may be retried.
    pub const RETRYABLE_WRITE_ERROR: &'static str = "RetryableWriteError";
    /// The server did nothing of the write.
    pub const NO_WRITES_PERFORMED: &'static str = "NoWritesPerformed";
    /// A change stream may resume after this error.
    pub const RESUMABLE_CHANGE_STREAM_ERROR: &'static str = "ResumableChangeStreamError";

    const NAMES: [&'static str; 5] = [
        Self::TRANSIENT_TRANSACTION_ERROR,
        Self::UNKNOWN_TRANSACTION_COMMIT_RESULT,
        Self::RETRYABLE_WRITE_ERROR,
        Self::NO_WRITES_PERFORMED,
        Self::RESUMABLE_CHANGE_STREAM_ERROR,
    ];

    /// Adds the label `name`; one this driver does not know is left out.
    pub(crate) fn add(&mut self, name: &str) {
        if let Some(i) = Self::NAMES.iter().position(|n| *n == name) {
            self.0 |= 1 << i;
        }
    }

    /// Whether the label `name` is set.
    pub fn has(&self, name: &str) -> bool {
        Self::NAMES.iter().position(|n| *n == name).is_some_and(|i| self.0 & 1 << i != 0)
    }

    /// Whether no label is set.
    pub fn is_empty(&self) -> bool {
        self.0 == 0
    }
}

/// An error the server sent for a command. Classify it by
/// [`code`](Self::code), not by the message.
#[derive(Debug, Default, Clone)]
pub struct DbError {
    /// The error code, such as 26 for a namespace that does not exist.
    pub code: i32,
    /// The code's name, such as `NamespaceNotFound`.
    pub code_name: String,
    /// The message.
    pub message: String,
    /// The error's labels, such as `TransientTransactionError`.
    pub labels: Labels,
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.code_name.is_empty() {
            write!(f, "code {}: {}", self.code, self.message)
        } else {
            write!(f, "{} ({}): {}", self.code_name, self.code, self.message)
        }
    }
}

impl std::error::Error for DbError {}

/// A write the server refused part of: the first document or statement it
/// refused, or the write concern it could not meet.
#[derive(Debug, Default, Clone)]
pub struct WriteError {
    /// The index, in the call, of the document or statement refused.
    pub index: usize,
    /// The error code, such as 11000 for a duplicate key.
    pub code: i32,
    /// The message.
    pub message: String,
    /// How many documents the call wrote (inserted, matched or deleted)
    /// before the error.
    pub n: u64,
    /// Whether this is the write concern's failure: the writes were made
    /// but not acknowledged as asked.
    pub write_concern: bool,
    /// The labels of the reply, such as `RetryableWriteError`.
    pub labels: Labels,
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.write_concern {
            write!(f, "write concern error {}: {}", self.code, self.message)
        } else {
            write!(f, "write error {} at index {}: {}", self.code, self.index, self.message)
        }
    }
}

impl std::error::Error for WriteError {}

/// Error codes a caller commonly branches on.
pub mod code {
    /// A key that already exists in a unique index.
    pub const DUPLICATE_KEY: i32 = 11000;
    /// A collection or database that does not exist.
    pub const NAMESPACE_NOT_FOUND: i32 = 26;
    /// A collection that already exists.
    pub const NAMESPACE_EXISTS: i32 = 48;
    /// The user or the password is wrong.
    pub const AUTHENTICATION_FAILED: i32 = 18;
    /// The user may not run the command.
    pub const UNAUTHORIZED: i32 = 13;
    /// A cursor the server no longer has.
    pub const CURSOR_NOT_FOUND: i32 = 43;
    /// A command the server does not know.
    pub const COMMAND_NOT_FOUND: i32 = 59;
    /// The command ran longer than its `maxTimeMS`.
    pub const MAX_TIME_MS_EXPIRED: i32 = 50;
    /// The server is not the primary.
    pub const NOT_WRITABLE_PRIMARY: i32 = 10107;
    /// The server is a secondary and the read did not allow it.
    pub const NOT_PRIMARY_NO_SECONDARY_OK: i32 = 13435;
    /// The server is neither primary nor secondary.
    pub const NOT_PRIMARY_OR_SECONDARY: i32 = 13436;
    /// The primary stepped down during the command.
    pub const PRIMARY_STEPPED_DOWN: i32 = 189;
    /// The server is shutting down.
    pub const SHUTDOWN_IN_PROGRESS: i32 = 91;
    /// The command was interrupted by a shutdown.
    pub const INTERRUPTED_AT_SHUTDOWN: i32 = 11600;
    /// The command was interrupted by a change of replica set state.
    pub const INTERRUPTED_DUE_TO_REPL_STATE_CHANGE: i32 = 11602;
    /// A host the server could not find.
    pub const HOST_NOT_FOUND: i32 = 7;
    /// A host the server could not reach.
    pub const HOST_UNREACHABLE: i32 = 6;
    /// A network timeout inside the cluster.
    pub const NETWORK_TIMEOUT: i32 = 89;
    /// A socket failure inside the cluster.
    pub const SOCKET_EXCEPTION: i32 = 9001;
    /// A time limit the server hit.
    pub const EXCEEDED_TIME_LIMIT: i32 = 262;
    /// Two transactions wrote the same document.
    pub const WRITE_CONFLICT: i32 = 112;
    /// A document that fails the collection's validator.
    pub const DOCUMENT_VALIDATION_FAILURE: i32 = 121;
}
