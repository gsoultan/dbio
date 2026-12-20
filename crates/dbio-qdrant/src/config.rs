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
    /// Plain text (HTTP/2 with prior knowledge): the default for
    /// `qdrant://`.
    #[default]
    Off,
    /// TLS with the server's certificate checked against the trusted roots
    /// and its name: the default for `qdrants://`.
    Verify,
    /// TLS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a client reaches the server: its address, API key and bounds.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) api_key: String,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Duration,
    pub(crate) max_response: usize,
    pub(crate) compress: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:6334`, plain text with no API key, a 30-second connect
    /// timeout and a minute for each read.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: 6334,
            api_key: String::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            read_timeout: Duration::from_secs(60),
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

    /// An API key, sent as the `api-key` header.
    pub fn api_key(&mut self, key: &str) -> &mut Self {
        self.api_key = key.into();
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

    /// Parses `qdrant://api-key@host:6334?options`, with the gRPC port,
    /// 6334 by default. `qdrant` (or `grpc`) is plain text; `qdrants` (or
    /// `grpcs`) is TLS. The options are `api_key` (or the user part), `tls`
    /// (`true`, or `insecure` to skip checking the certificate), `tls_ca`,
    /// `timeout` or `read_timeout`, `connect_timeout`, `max_response_size`
    /// and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as qdrant://"))?;
        let mut c = Config::new();
        c.tls = match scheme.to_ascii_lowercase().as_str() {
            "qdrant" | "grpc" => Tls::Off,
            "qdrants" | "grpcs" => Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        };
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let authority = rest.strip_suffix('/').unwrap_or(rest);
        if authority.contains('/') {
            return Err(Error::Config("a URL has no path"));
        }
        let hostport = match authority.rsplit_once('@') {
            Some((key, h)) => {
                c.api_key = decode(key, false)?;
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
                "api_key" => c.api_key = v,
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
        let c: Config = "qdrant://my%20key@db.example:7000?timeout=5s".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.api_key.as_str()), ("db.example", 7000, "my key"));
        assert_eq!((c.tls, c.read_timeout), (Tls::Off, Duration::from_secs(5)));
        let c: Config = "qdrant://h".parse().unwrap();
        assert_eq!((c.port, c.api_key.as_str()), (6334, ""));
        let c: Config = "qdrants://[::1]".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.tls), ("::1", 6334, Tls::Verify));
        let c: Config = "grpc://h/?tls=insecure&api_key=k".parse().unwrap();
        assert_eq!((c.tls, c.api_key.as_str()), (Tls::Insecure, "k"));
        for bad in [
            "mysql://h",
            "h:6334",
            "qdrant://h:x",
            "qdrant://h:0",
            "qdrant://h/a",
            "qdrant://h?bogus=1",
            "qdrant://h?tls=maybe",
            "qdrant://h?timeout=0",
            "qdrant://%zz@h",
            "qdrant://a b",
            "qdrant://",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
