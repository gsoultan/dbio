//! Connection settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// Gremlin Server's default port.
pub const DEFAULT_PORT: u16 = 8182;

/// The largest reply message taken by default. A broken or hostile server
/// cannot make the driver hold more.
pub const MAX_MESSAGE: usize = 64 << 20;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// No TLS (`gremlin://`, `ws://`).
    #[default]
    Off,
    /// TLS with the server's certificate checked against the trusted roots
    /// and its name (`gremlins://`, `wss://`).
    Verify,
    /// TLS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a connection is made.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) path: String,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) traversal_source: String,
    pub(crate) evaluation_timeout: Option<Duration>,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) max_message: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether `s` can go in a request line or a header as it is.
fn header_safe(s: &str) -> bool {
    !s.bytes().any(|b| b.is_ascii_control())
}

impl Config {
    /// `localhost:8182/gremlin`, no login, the server's own traversal
    /// source, a 10-second connect timeout.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: DEFAULT_PORT,
            path: "/gremlin".into(),
            user: String::new(),
            password: String::new(),
            traversal_source: String::new(),
            evaluation_timeout: None,
            headers: Vec::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(10)),
            io_timeout: None,
            max_message: MAX_MESSAGE,
        }
    }

    /// The server.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// The WebSocket's path, `/gremlin` by default. One with a control
    /// character or a space is refused at connect.
    pub fn path(&mut self, path: &str) -> &mut Self {
        self.path = if path.starts_with('/') { path.into() } else { format!("/{path}") };
        self
    }

    /// The login, for a server with authentication on: answered with SASL
    /// PLAIN when the server asks.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// The traversal source scripts know as `g`; empty leaves the server's.
    pub fn traversal_source(&mut self, name: &str) -> &mut Self {
        self.traversal_source = name.into();
        self
    }

    /// How long the server lets each script run; `None` leaves the
    /// server's setting.
    pub fn evaluation_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.evaluation_timeout = d;
        self
    }

    /// A header sent with the WebSocket upgrade, such as one a proxy or a
    /// signing scheme needs.
    pub fn header(&mut self, name: &str, value: &str) -> &mut Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// TLS.
    pub fn tls(&mut self, tls: Tls) -> &mut Self {
        self.tls = tls;
        self
    }

    /// A PEM file of certificate authorities to trust, in place of the
    /// public roots.
    pub fn tls_ca(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.tls_ca = Some(path.into());
        self
    }

    /// How long connecting, the TLS handshake and the WebSocket upgrade may
    /// take; `None` waits as long as the system does.
    pub fn connect_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.connect_timeout = d;
        self
    }

    /// How long a read or a write may wait once connected; `None` (the
    /// default) waits as long as a script runs.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }

    /// The largest reply message taken, in bytes.
    pub fn max_message(&mut self, n: usize) -> &mut Self {
        // Offsets into a message are kept in 32 bits.
        self.max_message = n.clamp(1024, u32::MAX as usize - 16);
        self
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.host.is_empty() || !header_safe(&self.host) || self.host.contains([' ', '/']) {
            return Err(Error::Config("an invalid host"));
        }
        if !header_safe(&self.path) || self.path.contains([' ', '#']) {
            return Err(Error::Config("an invalid path"));
        }
        for (k, v) in &self.headers {
            if k.is_empty() || !header_safe(k) || k.contains([':', ' ']) || !header_safe(v) {
                return Err(Error::Config("an invalid header"));
            }
        }
        Ok(())
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `gremlin://user:pass@host:8182/gremlin?traversal_source=g`.
    /// `gremlins://`, `wss://` and `https://` are TLS; `ws://` and
    /// `http://` are not. The options are `traversal_source`,
    /// `evaluation_timeout`, `connect_timeout`, `timeout`,
    /// `max_message_size`, `tls` (`true`, or `insecure` to skip checking
    /// the certificate), `tls_ca` and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as gremlin://"))?;
        let mut c = Config::new();
        match scheme.to_ascii_lowercase().as_str() {
            "gremlin" | "ws" | "http" => {}
            "gremlins" | "wss" | "https" => c.tls = Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        }
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = match rest.find('/') {
            Some(i) => rest.split_at(i),
            None => (rest, ""),
        };
        let hostport = match authority.rsplit_once('@') {
            Some((userinfo, h)) => {
                let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                c.user = decode(u, false)?;
                c.password = decode(p, false)?;
                h
            }
            None => authority,
        };
        let (host, port) = match hostport.strip_prefix('[') {
            Some(v6) => {
                let (host, after) = v6.split_once(']').ok_or(Error::Config("a malformed IPv6 host"))?;
                (host, after.strip_prefix(':'))
            }
            None => match hostport.rsplit_once(':') {
                Some((h, p)) => (h, Some(p)),
                None => (hostport, None),
            },
        };
        c.host = decode(host, false)?;
        c.port = match port {
            Some(p) => p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?,
            None => DEFAULT_PORT,
        };
        if path.len() > 1 {
            c.path = decode(path, false)?;
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            let dur = || duration(&v).map(|d| Some(d).filter(|d| !d.is_zero()));
            match k.as_str() {
                "traversal_source" => c.traversal_source = v,
                "evaluation_timeout" => c.evaluation_timeout = dur()?,
                "connect_timeout" => c.connect_timeout = dur()?,
                "timeout" | "io_timeout" => c.io_timeout = dur()?,
                "max_message_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_message_size"))?;
                    c.max_message(n);
                }
                "tls" => match v.as_str() {
                    "true" | "1" => {
                        if c.tls == Tls::Off {
                            c.tls = Tls::Verify;
                        }
                    }
                    "insecure" => c.tls = Tls::Insecure,
                    "false" | "0" if c.tls == Tls::Off => {}
                    _ => return Err(Error::Config("an invalid tls")),
                },
                "tls_ca" | "sslrootcert" => c.tls_ca = Some(PathBuf::from(v)),
                // The pool's settings, which the pool takes apart.
                "pool_max_conns" | "pool_min_conns" | "pool_max_conn_lifetime" | "pool_max_conn_idle_time" => {}
                _ => return Err(Error::Config("an unknown option")),
            }
        }
        c.check()?;
        Ok(c)
    }
}

/// A duration: a number of seconds, or a number and `ms`, `s` or `m`.
fn duration(v: &str) -> Result<Duration> {
    let bad = || Error::Config("an invalid duration");
    let (num, unit) = v.find(|c: char| !c.is_ascii_digit()).map_or((v, ""), |i| v.split_at(i));
    let n: u64 = num.parse().map_err(|_| bad())?;
    Ok(match unit {
        "" | "s" => Duration::from_secs(n),
        "ms" => Duration::from_millis(n),
        "m" => Duration::from_secs(n.saturating_mul(60)),
        _ => return Err(bad()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        let c: Config =
            "wss://ada:p%40ss@g.example:443/gremlin2?traversal_source=gmodern&evaluation_timeout=5s".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.path.as_str()), ("g.example", 443, "/gremlin2"));
        assert_eq!((c.user.as_str(), c.password.as_str()), ("ada", "p@ss"));
        assert_eq!(c.traversal_source, "gmodern");
        assert_eq!(c.tls, Tls::Verify);
        assert_eq!(c.evaluation_timeout, Some(Duration::from_secs(5)));
        let c: Config = "gremlin://[::1]?tls=insecure&max_message_size=4096".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.path.as_str()), ("::1", DEFAULT_PORT, "/gremlin"));
        assert_eq!((c.tls, c.max_message), (Tls::Insecure, 4096));
        for bad in [
            "ftp://h",
            "h:8182",
            "gremlin://h:x",
            "gremlin://h:0",
            "gremlin://h?x=1",
            "gremlin://h/a%0Ab",
            "gremlin://h/a b",
            "gremlin://h?tls=maybe",
            "gremlin://%zz@h",
            "gremlin://",
            "gremlin://h%0D",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
