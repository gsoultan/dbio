//! Client settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// The largest response body taken by default. A broken or hostile server
/// cannot make the client hold more.
pub const MAX_RESPONSE: usize = 64 << 20;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// Plain HTTP: the default for `arangodb://` and `http://`.
    #[default]
    Off,
    /// HTTPS with the server's certificate checked against the trusted
    /// roots and its name: the default for `arangodbs://` and `https://`.
    Verify,
    /// HTTPS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a client reaches the server: its address, login, database and
/// bounds.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) database: String,
    pub(crate) batch_size: u32,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Duration,
    pub(crate) max_response: usize,
    pub(crate) format: Format,
    /// Other coordinators, tried in turn when one cannot be reached.
    pub(crate) failover: Vec<(String, u16)>,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:8529`, the `_system` database, plain HTTP with no login,
    /// a 30-second connect timeout and a minute for each read.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: 8529,
            user: String::new(),
            password: String::new(),
            database: "_system".into(),
            batch_size: 0,
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            read_timeout: Duration::from_secs(60),
            max_response: MAX_RESPONSE,
            format: Format::Json,
            failover: Vec::new(),
        }
    }

    /// The server's host and port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// Another coordinator of the same cluster: when the one in use
    /// cannot be reached, the client opens its connection to the next, in
    /// turn, and stays there.
    pub fn failover(&mut self, host: &str, port: u16) -> &mut Self {
        self.failover.push((host.into(), port));
        self
    }

    /// A user and password, sent as HTTP basic authentication.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// The database; `_system` by default.
    pub fn database(&mut self, name: &str) -> &mut Self {
        self.database = if name.is_empty() { "_system".into() } else { name.into() };
        self
    }

    /// How many results a query's batch holds; 0, the default, leaves it to
    /// the server (1000).
    pub fn batch_size(&mut self, n: u32) -> &mut Self {
        self.batch_size = n;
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

    /// What the server answers in: [`Format::Json`] by default.
    pub fn format(&mut self, f: Format) -> &mut Self {
        self.format = f;
        self
    }

    /// The largest response body taken, in bytes.
    pub fn max_response(&mut self, n: usize) -> &mut Self {
        // Positions in a body are kept in 32 bits.
        self.max_response = n.clamp(1024, u32::MAX as usize >> 1);
        self
    }
}

/// What the server answers in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Format {
    /// JSON, the default.
    #[default]
    Json,
    /// VelocyPack, ArangoDB's binary JSON: smaller responses, written by
    /// the server with no JSON step, and results read with no JSON
    /// parsing. What the client hands out as JSON (whole results, nested
    /// values, documents, [`request`](crate::Conn::request)'s answers) is
    /// written as JSON from it when asked for.
    VelocyPack,
}

/// A `host:port`, `[v6]:port` or bare host of a URL; 8529 by default.
fn host_port(hostport: &str, decode: &dyn Fn(&str, bool) -> Result<String>) -> Result<(String, u16)> {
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
    let port = match port {
        Some(p) => p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?,
        None => 8529,
    };
    Ok((host, port))
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `arangodb://user:pass@host:8529/database?options`; several
    /// coordinators, separated by commas (`host1:8529,host2:8529`), are
    /// tried in turn. `arangodb`
    /// and `http` are plain HTTP, `arangodbs` and `https` HTTPS; the port is
    /// 8529 by default and the database `_system`. The options are
    /// `batch_size`, `tls` (`true`, or `insecure` to skip checking the
    /// certificate), `tls_ca`, `connect_timeout`, `read_timeout`,
    /// `max_response_size` and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as arangodb://"))?;
        let mut c = Config::new();
        c.tls = match scheme.to_ascii_lowercase().as_str() {
            "arangodb" | "http" => Tls::Off,
            "arangodbs" | "https" => Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        };
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let hostport = match authority.rsplit_once('@') {
            Some((userinfo, h)) => {
                let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                c.user = decode(u, false)?;
                c.password = decode(p, false)?;
                h
            }
            None => authority,
        };
        let db = decode(path.trim_matches('/'), false)?;
        if db.contains('/') {
            return Err(Error::Config("the path is the database"));
        }
        c.database(&db);
        let mut hosts = hostport.split(',');
        let (host, port) = host_port(hosts.next().unwrap_or_default(), &decode)?;
        c.host = host;
        c.port = port;
        for h in hosts {
            let (host, port) = host_port(h, &decode)?;
            c.failover.push((host, port));
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            match k.as_str() {
                "batch_size" => {
                    c.batch_size = v.parse().ok().filter(|&n| n > 0).ok_or(Error::Config("an invalid batch_size"))?;
                }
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
                "read_timeout" => {
                    let d = duration(&v)?;
                    if d.is_zero() {
                        return Err(Error::Config("an invalid read_timeout"));
                    }
                    c.read_timeout = d;
                }
                "max_response_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_response_size"))?;
                    c.max_response(n);
                }
                "format" => {
                    c.format = match v.as_str() {
                        "json" => Format::Json,
                        "velocypack" | "vpack" => Format::VelocyPack,
                        _ => return Err(Error::Config("format is json or velocypack")),
                    }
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
        let c: Config = "arangodb://root:p%40ss@db.example:9000/shop?batch_size=50&read_timeout=5s".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.database.as_str()), ("db.example", 9000, "shop"));
        assert_eq!((c.user.as_str(), c.password.as_str(), c.batch_size), ("root", "p@ss", 50));
        assert_eq!(c.format, Format::Json);
        let v: Config = "arangodb://h/?format=velocypack".parse().unwrap();
        assert_eq!((v.format, v.database.as_str()), (Format::VelocyPack, "_system"));
        assert!("arangodb://h/?format=xml".parse::<Config>().is_err());
        assert_eq!((c.tls, c.read_timeout), (Tls::Off, Duration::from_secs(5)));
        let c: Config = "https://[::1]".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.database.as_str(), c.tls), ("::1", 8529, "_system", Tls::Verify));
        let c: Config = "arangodb://h/?tls=insecure".parse().unwrap();
        assert_eq!((c.tls, c.database.as_str()), (Tls::Insecure, "_system"));
        for bad in [
            "mysql://h",
            "h:8529",
            "arangodb://h:x",
            "arangodb://h:0",
            "arangodb://h/a/b",
            "arangodb://h?bogus=1",
            "arangodb://h?tls=maybe",
            "arangodb://h?batch_size=0",
            "arangodb://%zz@h",
            "arangodb://a b",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
