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
    /// The server answered with an error reply, such as `WRONGTYPE` or
    /// `NOAUTH`. The connection is fine.
    Server(Box<ServerError>),
    /// The socket failed or timed out. The connection is closed.
    Io(std::io::Error),
    /// The server sent something RESP does not allow, or more than the
    /// limits allow. The connection is closed, since what it holds can no
    /// longer be trusted.
    Protocol(&'static str),
    /// The connection string or the configuration is invalid. The string
    /// itself is never quoted, since it can hold a password.
    Config(&'static str),
    /// A reply could not be converted to the type asked for. The connection
    /// is fine: the reply was read whole.
    Conversion {
        /// The reply's type, as its RESP marker (`$`, `:`, `*`, ...).
        reply: u8,
        /// The Rust type asked for.
        rust_type: &'static str,
    },
    /// A command was given no arguments, or a command that cannot run in
    /// this mode (a subscriber's connection, say).
    Usage(&'static str),
    /// A `MULTI`/`EXEC` transaction was not run: a command was refused as
    /// it was queued (the first such error is the source), or a watched key
    /// changed (`EXEC` answered null).
    TxAborted(Option<Box<ServerError>>),
    /// The connection was closed, by this side or after an earlier error.
    Closed,
}

impl Error {
    /// The server's error, if this is one.
    pub fn as_server(&self) -> Option<&ServerError> {
        match self {
            Error::Server(e) => Some(e),
            Error::TxAborted(Some(e)) => Some(e),
            _ => None,
        }
    }

    /// The server error's kind, such as `ERR`, `WRONGTYPE`, `MOVED`.
    pub fn kind(&self) -> Option<&str> {
        self.as_server().map(|e| e.kind.as_str())
    }

    /// Whether the error left the connection unusable. A server error, a
    /// conversion and an aborted transaction leave it ready for the next
    /// command.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::Closed)
    }

    pub(crate) fn conversion(reply: u8, rust_type: &'static str) -> Self {
        Error::Conversion { reply, rust_type }
    }

    pub(crate) fn server(text: &[u8]) -> Self {
        Error::Server(Box::new(ServerError::parse(text)))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Server(e) => e.fmt(f),
            Error::Io(e) => write!(f, "i/o: {e}"),
            Error::Protocol(m) => write!(f, "protocol violation: {m}"),
            Error::Config(m) => write!(f, "invalid configuration: {m}"),
            Error::Conversion { reply, rust_type } => {
                write!(f, "cannot convert a reply of type {:?} to {rust_type}", *reply as char)
            }
            Error::Usage(m) => f.write_str(m),
            Error::TxAborted(Some(e)) => write!(f, "transaction not run: {e}"),
            Error::TxAborted(None) => f.write_str("transaction not run: a watched key changed"),
            Error::Closed => f.write_str("the connection is closed"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Server(e) | Error::TxAborted(Some(e)) => Some(&**e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// An error reply: its kind, the first word, such as `ERR`, `WRONGTYPE`,
/// `NOAUTH` or `MOVED`, and the rest of its text.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ServerError {
    /// The first word of the error.
    pub kind: String,
    /// The rest.
    pub message: String,
}

impl ServerError {
    pub(crate) fn parse(text: &[u8]) -> ServerError {
        let text = String::from_utf8_lossy(text);
        match text.split_once(' ') {
            Some((k, m)) => ServerError { kind: k.to_owned(), message: m.to_owned() },
            None => ServerError { kind: text.into_owned(), message: String::new() },
        }
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() { f.write_str(&self.kind) } else { write!(f, "{} {}", self.kind, self.message) }
    }
}

impl std::error::Error for ServerError {}
