//! Errors.

use std::fmt;

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Gremlin Server's response status codes.
pub mod status {
    /// The request succeeded; this is its last message.
    pub const SUCCESS: u16 = 200;
    /// The request succeeded with no results.
    pub const NO_CONTENT: u16 = 204;
    /// More messages of results follow.
    pub const PARTIAL_CONTENT: u16 = 206;
    /// The login was refused.
    pub const UNAUTHORIZED: u16 = 401;
    /// The server asks for a login.
    pub const AUTHENTICATE: u16 = 407;
    /// The request was malformed.
    pub const MALFORMED_REQUEST: u16 = 498;
    /// The request's arguments were invalid.
    pub const INVALID_REQUEST_ARGUMENTS: u16 = 499;
    /// The server failed.
    pub const SERVER_ERROR: u16 = 500;
    /// The script did not compile.
    pub const SCRIPT_EVALUATION_ERROR: u16 = 597;
    /// The script ran past the evaluation timeout.
    pub const SERVER_TIMEOUT: u16 = 598;
    /// The results could not be serialized.
    pub const SERVER_SERIALIZATION_ERROR: u16 = 599;
}

/// Everything that can go wrong.
///
/// The enum is two words, the server's errors boxed, so a `Result<i64>`
/// costs nothing extra on the path that succeeds.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The server refused the request. The connection is still good.
    Server(Box<ServerError>),
    /// The socket failed. The connection is closed.
    Io(std::io::Error),
    /// The server sent something the protocol does not allow. The
    /// connection is closed.
    Protocol(&'static str),
    /// The server closed the WebSocket, with this code. The connection is
    /// closed.
    ClosedByServer(u16),
    /// The server refused the WebSocket upgrade, with this HTTP status.
    Upgrade(u16),
    /// The connection URL or the configuration is invalid. The URL itself is
    /// never quoted, since it can hold a password.
    Config(&'static str),
    /// TLS failed on the client's side.
    Tls(&'static str),
    /// A value could not be converted to or from its GraphSON type.
    Conversion(Box<ConversionError>),
    /// The call cannot be made as it stands. Nothing was sent.
    Usage(&'static str),
    /// A script that had to return a result returned none.
    NoRows,
    /// A script that had to return one result returned more.
    TooManyRows,
    /// The connection was closed, by this side or after an earlier error.
    Closed,
}

/// Why a conversion failed.
#[derive(Debug)]
pub struct ConversionError {
    /// The GraphSON type (`g:Int64`, `string`, `g:Vertex`, ...).
    pub graphson_type: &'static str,
    /// The Rust type.
    pub rust_type: &'static str,
    /// What went wrong.
    pub reason: &'static str,
}

/// A failure the server reported.
#[derive(Debug, Clone, Default)]
pub struct ServerError {
    /// The response status, one of [`status`]: 597 for a script that
    /// failed, 598 for one that ran too long, 401 for a refused login.
    pub code: u16,
    /// The server's message.
    pub message: String,
    /// The Java exceptions' classes, outermost first, when the server
    /// names them.
    pub exceptions: Vec<String>,
}

impl Error {
    pub(crate) fn conversion(graphson_type: &'static str, rust_type: &'static str, reason: &'static str) -> Error {
        Error::Conversion(Box::new(ConversionError { graphson_type, rust_type, reason }))
    }

    /// The server's error, if this is one.
    pub fn as_server(&self) -> Option<&ServerError> {
        match self {
            Error::Server(e) => Some(e),
            _ => None,
        }
    }

    /// The response status, for a server error.
    pub fn code(&self) -> Option<u16> {
        self.as_server().map(|e| e.code)
    }

    /// Whether the error left the connection unusable.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_) | Error::ClosedByServer(_) | Error::Tls(_) | Error::Closed)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Server(e) if e.message.is_empty() => write!(f, "gremlin: the server reported an error ({})", e.code),
            Error::Server(e) => write!(f, "gremlin: {} ({})", e.message, e.code),
            Error::Io(e) => write!(f, "gremlin: I/O: {e}"),
            Error::Protocol(m) => write!(f, "gremlin: protocol: {m}"),
            Error::ClosedByServer(c) => write!(f, "gremlin: the server closed the connection ({c})"),
            Error::Upgrade(s) => write!(f, "gremlin: the server answered the WebSocket upgrade with HTTP {s}"),
            Error::Config(m) => write!(f, "gremlin: configuration: {m}"),
            Error::Tls(m) => write!(f, "gremlin: TLS: {m}"),
            Error::Conversion(c) => {
                write!(f, "gremlin: cannot convert {} to {}: {}", c.graphson_type, c.rust_type, c.reason)
            }
            Error::Usage(m) => write!(f, "gremlin: {m}"),
            Error::NoRows => f.write_str("gremlin: no results"),
            Error::TooManyRows => f.write_str("gremlin: more than one result"),
            Error::Closed => f.write_str("gremlin: the connection is closed"),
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
