//! Client settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// Milvus's gRPC port.
pub const DEFAULT_PORT: u16 = 19530;

/// The largest response body taken by default. A broken or hostile server
/// cannot make the client hold more.
pub const MAX_RESPONSE: usize = 64 << 20;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// Plain text (HTTP/2 with prior knowledge): the default for
    /// `milvus://`.
    #[default]
    Off,
    /// TLS with the server's certificate checked against the trusted roots
    /// and its name: the default for `milvuss://`.
    Verify,
    /// TLS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a client reaches the server: its address, login, database and
/// bounds.
#[derive(Clone)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) token: String,
    pub(crate) database: String,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Duration,
    pub(crate) load_timeout: Duration,
    pub(crate) max_response: usize,
    pub(crate) compress: bool,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The password and token are left out.
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("database", &self.database)
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:19530`, plain text with no login, the default database,
    /// a 30-second connect timeout, a minute for each read and ten for a
    /// collection to load.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: DEFAULT_PORT,
            user: String::new(),
            password: String::new(),
            token: String::new(),
            database: String::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            read_timeout: Duration::from_secs(60),
            load_timeout: Duration::from_secs(600),
            max_response: MAX_RESPONSE,
            compress: false,
        }
    }

    /// The server's host and gRPC port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// A user and password, for a server with authentication on.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// A token, such as a Zilliz Cloud API key or `user:password`, sent in
    /// place of a user and password.
    pub fn token(&mut self, token: &str) -> &mut Self {
        self.token = token.into();
        self
    }

    /// The database; empty is `default`.
    pub fn database(&mut self, name: &str) -> &mut Self {
        self.database = name.into();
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

    /// How long connecting may take; `None` waits as long as the system
    /// does.
    pub fn connect_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.connect_timeout = d;
        self
    }

    /// How long one read or write on the socket may wait.
    pub fn read_timeout(&mut self, d: Duration) -> &mut Self {
        self.read_timeout = d.max(Duration::from_millis(1));
        self
    }

    /// How long [`load_collection`](crate::Conn::load_collection) waits for
    /// a collection to load.
    pub fn load_timeout(&mut self, d: Duration) -> &mut Self {
        self.load_timeout = d;
        self
    }

    /// gRPC compression: requests of a kilobyte or more are sent gzipped,
    /// and the server is told it may answer gzipped. It saves bandwidth on
    /// large upserts and searches over a slow link, at the cost of CPU on
    /// both ends; off by default.
    pub fn compress(&mut self, on: bool) -> &mut Self {
        self.compress = on;
        self
    }

    /// The largest response body taken, in bytes.
    pub fn max_response(&mut self, n: usize) -> &mut Self {
        // Positions in a body are kept in 32 bits.
        self.max_response = n.clamp(1024, u32::MAX as usize >> 1);
        self
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `milvus://user:password@host:19530/database?options`, with
    /// the gRPC port, 19530 by default. `milvus` (or `grpc`, `http`) is
    /// plain text; `milvuss` (or `grpcs`, `https`) is TLS. The options are
    /// `token`, `db_name` (or `database`), `tls` (`true`, or `insecure` to
    /// skip checking the certificate), `tls_ca`, `timeout` or
    /// `read_timeout`, `connect_timeout`, `load_timeout`,
    /// `max_response_size` and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as milvus://"))?;
        let mut c = Config::new();
        c.tls = match scheme.to_ascii_lowercase().as_str() {
            "milvus" | "grpc" | "http" => Tls::Off,
            "milvuss" | "grpcs" | "https" => Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        };
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let path = path.trim_matches('/');
        if path.contains('/') {
            return Err(Error::Config("the path is /database"));
        }
        c.database = decode(path, false)?;
        let hostport = match authority.rsplit_once('@') {
            Some((login, h)) => {
                let (user, password) = login.split_once(':').unwrap_or((login, ""));
                c.user = decode(user, false)?;
                c.password = decode(password, false)?;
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
        let host = decode(host, false)?;
        if host.is_empty() || !host.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-:".contains(&b)) {
            return Err(Error::Config("an invalid host"));
        }
        c.host = host;
        if let Some(p) = port {
            c.port = p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?;
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            match k.as_str() {
                "token" => c.token = v,
                "db_name" | "database" => c.database = v,
                "tls" => {
                    c.tls = match v.as_str() {
                        "true" | "1" => Tls::Verify,
                        "insecure" => Tls::Insecure,
                        "false" | "0" => Tls::Off,
                        _ => return Err(Error::Config("tls is true, false or insecure")),
                    }
                }
                "tls_ca" | "sslrootcert" => c.tls_ca = Some(PathBuf::from(v)),
                "connect_timeout" => c.connect_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "timeout" | "read_timeout" => {
                    let d = duration(&v)?;
                    if d.is_zero() {
                        return Err(Error::Config("an invalid timeout"));
                    }
                    c.read_timeout = d;
                }
                "load_timeout" => c.load_timeout = duration(&v)?,
                "compress" | "grpc_compression" => {
                    c.compress = match v.as_str() {
                        "gzip" | "true" | "1" => true,
                        "none" | "identity" | "false" | "0" => false,
                        _ => return Err(Error::Config("compress is gzip or none")),
                    }
                }
                "max_response_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_response_size"))?;
                    c.max_response(n);
                }
                "pool_max_conns" | "pool_min_conns" | "pool_max_conn_lifetime" | "pool_max_conn_idle_time" => {}
                _ => return Err(Error::Config("an unknown option")),
            }
        }
        Ok(c)
    }
}

/// A duration: a number of seconds, or a number and `ms`, `s`, `m` or `h`.
fn duration(v: &str) -> Result<Duration> {
    let bad = || Error::Config("an invalid duration");
    let (num, unit) = v.find(|c: char| !c.is_ascii_digit()).map_or((v, ""), |i| v.split_at(i));
    let n: u64 = num.parse().map_err(|_| bad())?;
    Ok(match unit {
        "" | "s" => Duration::from_secs(n),
        "ms" => Duration::from_millis(n),
        "m" => Duration::from_secs(n.saturating_mul(60)),
        "h" => Duration::from_secs(n.saturating_mul(3600)),
        _ => return Err(bad()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        let c: Config = "milvus://root:Mil%20vus@db.example:7000/books?timeout=5s".parse().unwrap();
        assert_eq!(
            (c.host.as_str(), c.port, c.user.as_str(), c.password.as_str()),
            ("db.example", 7000, "root", "Mil vus")
        );
        assert_eq!((c.tls, c.read_timeout, c.database.as_str()), (Tls::Off, Duration::from_secs(5), "books"));
        let c: Config = "milvus://h".parse().unwrap();
        assert_eq!((c.port, c.user.as_str(), c.database.as_str()), (19530, "", ""));
        let c: Config = "milvuss://[::1]/".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.tls), ("::1", 19530, Tls::Verify));
        let c: Config = "grpc://h/?tls=insecure&token=a:b&db_name=x&load_timeout=1m".parse().unwrap();
        assert_eq!((c.tls, c.token.as_str(), c.database.as_str()), (Tls::Insecure, "a:b", "x"));
        assert_eq!(c.load_timeout, Duration::from_secs(60));
        assert!(!format!("{:?}", "milvus://u:secret@h".parse::<Config>().unwrap()).contains("secret"));
        for bad in [
            "mysql://h",
            "h:19530",
            "milvus://h:x",
            "milvus://h:0",
            "milvus://h/a/b",
            "milvus://h?bogus=1",
            "milvus://h?tls=maybe",
            "milvus://h?timeout=0",
            "milvus://%zz@h",
            "milvus://a b",
            "milvus://",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
