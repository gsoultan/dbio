//! Client settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// The largest response body taken by default. A broken or hostile server
/// cannot make the client hold more.
pub const MAX_RESPONSE: usize = 256 << 20;

/// How the connections use TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// Plain HTTP: the default for `http://`.
    #[default]
    Off,
    /// HTTPS with the server's certificate checked against the trusted
    /// roots and its name: the default for `https://`.
    Verify,
    /// HTTPS without checking the certificate (`insecure=true`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a client reaches the cluster: its nodes, its login, and its bounds.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) nodes: Vec<(String, u16)>,
    /// A path every request goes under, such as `/es` behind a proxy; empty
    /// or starting with `/`, with no `/` at its end.
    pub(crate) path: String,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) api_key: String,
    pub(crate) bearer: String,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Duration,
    pub(crate) dead_timeout: Duration,
    pub(crate) max_response: usize,
    pub(crate) fetch_size: u32,
    pub(crate) compression: bool,
    pub(crate) sniff_on_start: bool,
    pub(crate) sniff_interval: Option<Duration>,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:9200` over plain HTTP with no login, a 30-second connect
    /// timeout, a minute for each read, and a node that failed passed over
    /// for 30 seconds.
    pub fn new() -> Self {
        Config {
            nodes: Vec::new(),
            path: String::new(),
            user: String::new(),
            password: String::new(),
            api_key: String::new(),
            bearer: String::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            read_timeout: Duration::from_secs(60),
            dead_timeout: Duration::from_secs(30),
            max_response: MAX_RESPONSE,
            fetch_size: 0,
            compression: false,
            sniff_on_start: false,
            sniff_interval: None,
        }
    }

    /// Adds a node. Requests go to each in turn; one that fails to answer
    /// is passed over for the dead timeout. With none, `localhost:9200`.
    pub fn node(&mut self, host: &str, port: u16) -> &mut Self {
        self.nodes.push((host.into(), port));
        self
    }

    /// Forgets the nodes, such as those a URL named.
    pub fn clear_nodes(&mut self) -> &mut Self {
        self.nodes.clear();
        self
    }

    /// A path every request goes under, such as `/es` for a cluster behind
    /// a proxy.
    pub fn path(&mut self, path: &str) -> &mut Self {
        let p = path.trim_end_matches('/');
        self.path = if p.is_empty() || p.starts_with('/') { p.into() } else { format!("/{p}") };
        self
    }

    /// A user and password for HTTP basic authentication.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// An Elasticsearch API key, the base64 of `id:key` as the server
    /// hands it out, in place of a user.
    pub fn api_key(&mut self, key: &str) -> &mut Self {
        self.api_key = key.into();
        self
    }

    /// A bearer token, in place of a user.
    pub fn bearer_token(&mut self, token: &str) -> &mut Self {
        self.bearer = token.into();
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

    /// Gzip: request bodies of 1 KiB or more are sent packed
    /// (`Content-Encoding: gzip`), and the cluster is asked to pack its
    /// answers (`Accept-Encoding: gzip`), which are unpacked as they are
    /// read. Fewer bytes on the wire for some CPU: worth it across a slow
    /// or metered link, not on a local one.
    pub fn compression(&mut self, on: bool) -> &mut Self {
        self.compression = on;
        self
    }

    /// Asks the cluster for its nodes (`GET /_nodes/http`) when the client
    /// connects, and uses those in place of the ones configured.
    pub fn sniff_on_start(&mut self, on: bool) -> &mut Self {
        self.sniff_on_start = on;
        self
    }

    /// Asks the cluster for its nodes again this long after the last time,
    /// before a request: nodes added are used, nodes gone are dropped.
    pub fn sniff_interval(&mut self, every: Option<Duration>) -> &mut Self {
        self.sniff_interval = every.filter(|d| !d.is_zero());
        self
    }

    /// How long one read or write on the socket may wait.
    pub fn read_timeout(&mut self, d: Duration) -> &mut Self {
        self.read_timeout = d.max(Duration::from_millis(1));
        self
    }

    /// How long a node that failed is passed over.
    pub fn dead_timeout(&mut self, d: Duration) -> &mut Self {
        self.dead_timeout = d;
        self
    }

    /// How many rows a SQL query reads a page at a time; 0, the default,
    /// leaves it to the cluster (1000).
    pub fn fetch_size(&mut self, n: u32) -> &mut Self {
        self.fetch_size = n;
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

    /// Parses one or more nodes separated by commas, the login in the
    /// first: `https://elastic:secret@es1:9200,es2:9200/prefix?api_key=...`.
    /// `http` and `https` are as they are; `elasticsearch`, `elastic` and
    /// `opensearch` mean http, and with an `s` on the end, https. The port
    /// is 9200 by default. The options are `api_key`, `bearer_token`,
    /// `insecure` (`true` to skip checking the certificate), `tls_ca`,
    /// `connect_timeout`, `read_timeout`, `dead_timeout`, `fetch_size`,
    /// `max_response_size` and the pool's.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as https://"))?;
        let mut c = Config::new();
        c.tls = match scheme.to_ascii_lowercase().as_str() {
            "http" | "elasticsearch" | "elastic" | "opensearch" => Tls::Off,
            "https" | "elasticsearchs" | "elastics" | "opensearchs" => Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        };
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        if path.contains(['?', ' ', '\r', '\n']) {
            return Err(Error::Config("an invalid path"));
        }
        c.path(path);
        let hosts = match authority.rsplit_once('@') {
            Some((userinfo, h)) => {
                let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                c.user = decode(u, false)?;
                c.password = decode(p, false)?;
                h
            }
            None => authority,
        };
        for hostport in hosts.split(',').map(str::trim) {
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
                None => 9200,
            };
            c.nodes.push((host, port));
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            let flag = || match v.as_str() {
                "true" | "1" => Ok(true),
                "false" | "0" => Ok(false),
                _ => Err(Error::Config("a flag is true or false")),
            };
            match k.as_str() {
                "api_key" => c.api_key = v,
                "bearer_token" => c.bearer = v,
                "insecure" => {
                    if flag()? {
                        c.tls = Tls::Insecure;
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
                "dead_timeout" => c.dead_timeout = duration(&v)?,
                "max_response_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_response_size"))?;
                    c.max_response(n);
                }
                "compress" | "compression" => c.compression = flag()?,
                "sniff" | "sniff_on_start" => c.sniff_on_start = flag()?,
                "sniff_interval" => c.sniff_interval = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "fetch_size" => c.fetch_size = v.parse().map_err(|_| Error::Config("an invalid fetch_size"))?,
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
        let c: Config =
            "https://elastic:p%40ss@es1:9201, es2 ,[::1]/proxy/es/?api_key=k%3D&read_timeout=5s".parse().unwrap();
        assert_eq!(c.nodes, [("es1".into(), 9201), ("es2".into(), 9200), ("::1".into(), 9200)]);
        assert_eq!((c.user.as_str(), c.password.as_str(), c.api_key.as_str()), ("elastic", "p@ss", "k="));
        assert_eq!((c.path.as_str(), c.tls, c.read_timeout), ("/proxy/es", Tls::Verify, Duration::from_secs(5)));
        let c: Config = "http://h?compress=true&sniff=1&sniff_interval=5m".parse().unwrap();
        assert!(c.compression && c.sniff_on_start);
        assert_eq!(c.sniff_interval, Some(Duration::from_secs(300)));
        let c: Config = "opensearch://h?insecure=true".parse().unwrap();
        assert_eq!((c.tls, c.path.as_str()), (Tls::Insecure, ""));
        let c: Config = "elasticsearchs://h".parse().unwrap();
        assert_eq!(c.tls, Tls::Verify);
        for bad in [
            "mysql://h",
            "h:9200",
            "http://h:x",
            "http://h:0",
            "http://h,,i",
            "http://h?bogus=1",
            "http://h?insecure=maybe",
            "http://h?read_timeout=0",
            "http://%zz@h",
            "http://a b",
            "http://h/a b",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
