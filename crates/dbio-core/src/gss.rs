//! Kerberos logins: a GSSAPI client context (MIT or Heimdal Kerberos on
//! Unix, SSPI on Windows, through the `cross-krb5` crate) and the SASL
//! GSSAPI exchange of RFC 4752 that MongoDB, HiveServer2 and others run
//! over it. The ticket comes from the credential cache (`kinit`) or, on
//! Windows, the logged-on user.
//!
//! Only logins use it, so what it allocates is not on any hot path.

use cross_krb5::{ClientCtx, InitiateFlags, K5Ctx, PendingClientCtx, Step};

/// A Kerberos error: the library's message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Kerberos: {}", self.0)
    }
}

impl std::error::Error for Error {}

fn err(e: impl std::fmt::Display) -> Error {
    Error(e.to_string())
}

/// Where a context stands.
enum State {
    Pending(PendingClientCtx),
    Done(ClientCtx),
    Gone,
}

/// A client's security context with one service.
pub struct Client {
    state: State,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").field("complete", &self.is_complete()).finish()
    }
}

/// The service principal `service/host`, with `@realm` when one is given:
/// what a server's keytab holds, such as `postgres/db1.example.com`.
pub fn principal(service: &str, host: &str, realm: Option<&str>) -> String {
    match realm {
        Some(r) if !r.is_empty() => format!("{service}/{host}@{r}"),
        _ => format!("{service}/{host}"),
    }
}

/// How a context is started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// SPNEGO tokens rather than Kerberos ones, where the platform makes
    /// them (Windows: the Negotiate package). HTTP `Negotiate` servers
    /// and SQL Server take either.
    pub negotiate: bool,
    /// Asks the server to prove itself too (on by default in GSSAPI;
    /// some HTTP servers never send the reply that would).
    pub no_mutual: bool,
}

impl Client {
    /// Starts a context with `target` (`service/host[@REALM]`) as the
    /// user of the credential cache, or as `user` when given (a principal
    /// whose ticket is in the cache). Returns the first token to send.
    pub fn new(target: &str, user: Option<&str>, opts: Options) -> Result<(Client, Vec<u8>), Error> {
        let mut flags = InitiateFlags::empty();
        if opts.negotiate {
            flags |= InitiateFlags::NEGOTIATE_TOKEN;
        }
        if opts.no_mutual {
            flags |= InitiateFlags::DISABLE_MUTUAL_AUTH;
        }
        let (pending, token) = ClientCtx::new(flags, user, target, None).map_err(err)?;
        Ok((Client { state: State::Pending(pending) }, token.to_vec()))
    }

    /// Takes the server's token; returns the next one to send, empty when
    /// there is none.
    pub fn step(&mut self, token: &[u8]) -> Result<Vec<u8>, Error> {
        match std::mem::replace(&mut self.state, State::Gone) {
            State::Pending(p) => match p.step(token).map_err(err)? {
                Step::Finished((ctx, tok)) => {
                    let out = tok.map(|t| t.to_vec()).unwrap_or_default();
                    self.state = State::Done(ctx);
                    Ok(out)
                }
                Step::Continue((p, tok)) => {
                    let out = tok.to_vec();
                    self.state = State::Pending(p);
                    Ok(out)
                }
            },
            State::Done(ctx) => {
                self.state = State::Done(ctx);
                if token.is_empty() {
                    Ok(Vec::new())
                } else {
                    Err(Error("a token after the context was complete".into()))
                }
            }
            State::Gone => Err(Error("the context failed before".into())),
        }
    }

    /// Whether the context is established.
    pub fn is_complete(&self) -> bool {
        matches!(self.state, State::Done(_))
    }

    fn ctx(&mut self) -> Result<&mut ClientCtx, Error> {
        match &mut self.state {
            State::Done(c) => Ok(c),
            _ => Err(Error("the context is not established".into())),
        }
    }

    /// Wraps `msg` for the server, sealed when `encrypt`.
    pub fn wrap(&mut self, encrypt: bool, msg: &[u8]) -> Result<Vec<u8>, Error> {
        let c = self.ctx()?;
        c.wrap(encrypt, msg).map(|b| b.to_vec()).map_err(err)
    }

    /// Unwraps a message the server wrapped.
    pub fn unwrap(&mut self, msg: &[u8]) -> Result<Vec<u8>, Error> {
        let c = self.ctx()?;
        c.unwrap(msg).map(|b| b.to_vec()).map_err(err)
    }

    /// The last message of SASL GSSAPI (RFC 4752): the server's wrapped
    /// offer of security layers in, the client's choice out: no security
    /// layer (the connection has TLS, or none), for `authzid` (empty: the
    /// principal itself).
    pub fn sasl_layer(&mut self, offer: &[u8], authzid: &str) -> Result<Vec<u8>, Error> {
        let o = self.unwrap(offer)?;
        let &[layers, ..] = o.as_slice() else {
            return Err(Error("a short security layer offer".into()));
        };
        if o.len() != 4 {
            return Err(Error("a security layer offer that is not four bytes".into()));
        }
        if layers & 1 == 0 {
            return Err(Error("the server requires a security layer, which this client does not run".into()));
        }
        let mut reply = Vec::with_capacity(4 + authzid.len());
        reply.extend_from_slice(&[1, 0, 0, 0]);
        reply.extend_from_slice(authzid.as_bytes());
        self.wrap(false, &reply)
    }
}

/// An HTTP `Authorization` value for SPNEGO (RFC 4559): `Negotiate `
/// and a fresh token for `target` (`HTTP/host[@REALM]`), as `user` or the
/// credential cache's user. Each request takes a new one, since a server
/// refuses a token it has seen. `out` is cleared first.
pub fn negotiate(target: &str, user: Option<&str>, out: &mut String) -> Result<(), Error> {
    let opts = Options { negotiate: true, no_mutual: true };
    let (_, token) = Client::new(target, user, opts)?;
    out.clear();
    out.push_str("Negotiate ");
    crate::base64::encode(&token, out);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn principals() {
        assert_eq!(principal("postgres", "db1", None), "postgres/db1");
        assert_eq!(principal("HTTP", "trino.example.com", Some("EXAMPLE.COM")), "HTTP/trino.example.com@EXAMPLE.COM");
        assert_eq!(principal("hive", "h", Some("")), "hive/h");
    }

    #[test]
    fn an_unknown_service_is_an_error() {
        // No ticket, or no such principal: an error, never a panic.
        let r = Client::new("nosuchservice/nosuchhost.invalid@NO.SUCH.REALM", None, Options::default());
        assert!(r.is_err());
    }
}
