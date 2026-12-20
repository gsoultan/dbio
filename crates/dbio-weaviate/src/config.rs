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
    /// Plain HTTP: the default for `weaviate://` and `http://`.
    #[default]
    Off,
    /// HTTPS with the server's certificate checked against the trusted
    /// roots and its name: the default for `weaviates://` and `https://`.
    Verify,
    /// HTTPS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a client reaches the server: its address, API key, headers and
/// bounds.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    /// 0 until set: 8080, or 443 over TLS.
    pub(crate) port: u16,
    pub(crate) api_key: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Duration,
    pub(crate) max_response: usize,
    pub(crate) grpc_port: u16,
    pub(crate) grpc_compress: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:8080`, plain HTTP with no API key, a 30-second connect
    /// timeout and a minute for each read.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: 0,
            api_key: String::new(),
            headers: Vec::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            read_timeout: Duration::from_secs(60),
            max_response: MAX_RESPONSE,
            grpc_port: 50051,
            grpc_compress: false,
        }
    }

    /// The server's host and port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// An API key, sent as a bearer token.
    pub fn api_key(&mut self, key: &str) -> &mut Self {
        self.api_key = key.into();
        self
    }

    /// A header sent with every request, such as the `X-OpenAI-Api-Key` a
    /// vectorizer module needs.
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

    /// The largest response body taken, in bytes.
    pub fn max_response(&mut self, n: usize) -> &mut Self {
        // Positions in a body are kept in 32 bits.
        self.max_response = n.clamp(1024, u32::MAX as usize >> 1);
        self
    }

    /// The gRPC API's port, for [`GrpcConn`](crate::GrpcConn): 50051 by
    /// default. It shares the host, API key, TLS and timeouts.
    pub fn grpc_port(&mut self, port: u16) -> &mut Self {
        self.grpc_port = port;
        self
    }

    /// gRPC compression: requests of a kilobyte or more are sent gzipped,
    /// and the server may answer gzipped. Off by default.
    pub fn grpc_compress(&mut self, on: bool) -> &mut Self {
        self.grpc_compress = on;
        self
    }

    /// The port: as set, or 8080, or 443 over TLS.
    pub(crate) fn port(&self) -> u16 {
        match (self.port, self.tls) {
            (0, Tls::Off) => 8080,
            (0, _) => 443,
            (p, _) => p,
        }
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `weaviate://api-key@host:8080?options`. `weaviate` and `http`
    /// are plain HTTP, on port 8080 by default; `weaviates` and `https` are
    /// HTTPS, on 443. The options are `api_key` (or the user part), `tls`
    /// (`true`, or `insecure` to skip checking the certificate), `tls_ca`,
    /// `timeout` or `read_timeout`, `connect_timeout`, `max_response_size`,
    /// `grpc_port`, `grpc_compress` (`gzip` or `none`) and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as weaviate://"))?;
        let mut c = Config::new();
        c.tls = match scheme.to_ascii_lowercase().as_str() {
            "weaviate" | "http" => Tls::Off,
            "weaviates" | "https" => Tls::Verify,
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
                "max_response_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_response_size"))?;
                    c.max_response(n);
                }
                "grpc_port" => {
                    c.grpc_port = v.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid grpc_port"))?;
                }
                "grpc_compress" => {
                    c.grpc_compress = match v.as_str() {
                        "gzip" | "true" | "1" => true,
                        "none" | "false" | "0" => false,
                        _ => return Err(Error::Config("grpc_compress is gzip or none")),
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
        let c: Config = "weaviate://my%20key@db.example:9000?timeout=5s".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port(), c.api_key.as_str()), ("db.example", 9000, "my key"));
        assert_eq!((c.tls, c.read_timeout), (Tls::Off, Duration::from_secs(5)));
        let c: Config = "weaviate://h".parse().unwrap();
        assert_eq!((c.port(), c.api_key.as_str()), (8080, ""));
        let c: Config = "https://[::1]".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port(), c.tls), ("::1", 443, Tls::Verify));
        let c: Config = "weaviate://h/?tls=insecure&api_key=k".parse().unwrap();
        assert_eq!((c.tls, c.port(), c.api_key.as_str()), (Tls::Insecure, 443, "k"));
        for bad in [
            "mysql://h",
            "h:8080",
            "weaviate://h:x",
            "weaviate://h:0",
            "weaviate://h/a",
            "weaviate://h?bogus=1",
            "weaviate://h?tls=maybe",
            "weaviate://h?timeout=0",
            "weaviate://h?grpc_port=0",
            "weaviate://h?grpc_compress=lz4",
            "weaviate://%zz@h",
            "weaviate://a b",
            "weaviate://",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
