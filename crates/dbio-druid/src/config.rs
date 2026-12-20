//! Client settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// The largest response read whole by default: every response but a
/// query's rows. A broken or hostile server cannot make the client hold
/// more.
pub const MAX_RESPONSE: usize = 64 << 20;
/// The longest row of a query's results taken by default.
pub const MAX_ROW: usize = 16 << 20;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// Plain HTTP: the default for `druid://`.
    #[default]
    Off,
    /// HTTPS with the server's certificate checked against the trusted
    /// roots and its name: the default for `druids://`, or `tls=true`.
    Verify,
    /// HTTPS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How a client reaches Druid, its router or a broker, and the query
/// context it sends with every query.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    /// Names and values, each value already JSON.
    pub(crate) context: Vec<(String, String)>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Duration,
    pub(crate) max_response: usize,
    pub(crate) max_row: usize,
    pub(crate) kerberos_service: String,
    pub(crate) kerberos_principal: String,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// A context value as JSON: `true`, `false` and integers as such, anything
/// else a string.
pub(crate) fn context_json(value: &str) -> String {
    if value == "true" || value == "false" || value.parse::<i64>().is_ok() {
        return value.to_owned();
    }
    let mut out = Vec::with_capacity(value.len() + 2);
    crate::value::json_string(&mut out, value);
    String::from_utf8(out).unwrap_or_default()
}

impl Config {
    /// `localhost:8888` over plain HTTP with no credentials, a 30-second
    /// connect timeout and five minutes for each read.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: 8888,
            user: String::new(),
            password: String::new(),
            context: Vec::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            read_timeout: Duration::from_secs(300),
            max_response: MAX_RESPONSE,
            max_row: MAX_ROW,
            kerberos_service: String::new(),
            kerberos_principal: String::new(),
        }
    }

    /// The router, or a broker for queries alone.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// A user and password for HTTP basic authentication, which Druid's
    /// basic security extension checks.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// Kerberos (SPNEGO), for a cluster with the `druid-kerberos`
    /// extension: each request carries `Authorization: Negotiate` with a
    /// fresh token for the principal `service/host` (`service` usually
    /// `HTTP`, as in `druid.auth.authenticator.kerberos.serverPrincipal`),
    /// from the ticket in the credential cache (`kinit`). Needs the
    /// `gssapi` feature. Each request's token is made anew, which
    /// allocates: Kerberos is not on the zero-allocation path.
    pub fn kerberos(&mut self, service: &str) -> &mut Self {
        self.kerberos_service = service.into();
        self
    }

    /// The client principal to use, of those whose tickets are in the
    /// credential cache; empty, the default, is the cache's own.
    pub fn kerberos_principal(&mut self, principal: &str) -> &mut Self {
        self.kerberos_principal = principal.into();
        self
    }

    /// A query context entry sent with every query, such as `sqlTimeZone`
    /// or `timeout`: `true`, `false` and integers are sent as such, any
    /// other value as a string. A later entry of the same name wins.
    pub fn context(&mut self, name: &str, value: &str) -> &mut Self {
        self.context.push((name.into(), context_json(value)));
        self
    }

    /// A query context entry whose value is JSON as it is written, such as
    /// a string that looks like a number (`"\"7\""`) or an object.
    pub fn context_json(&mut self, name: &str, json: &str) -> &mut Self {
        self.context.push((name.into(), json.into()));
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

    /// How long one read or write on the socket may wait: a server gone
    /// silent, or a query that sends nothing for this long, ends with an
    /// error. Druid's own `timeout` context entry bounds a query on the
    /// server.
    pub fn read_timeout(&mut self, d: Duration) -> &mut Self {
        self.read_timeout = d.max(Duration::from_millis(1));
        self
    }

    /// The largest response read whole, in bytes: every response but a
    /// query's rows.
    pub fn max_response(&mut self, n: usize) -> &mut Self {
        // Positions in the buffer are kept in 32 bits.
        self.max_response = n.clamp(1024, u32::MAX as usize >> 1);
        self
    }

    /// The longest row of a query's results, in bytes.
    pub fn max_row(&mut self, n: usize) -> &mut Self {
        self.max_row = n.clamp(1024, u32::MAX as usize >> 1);
        self
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `druid://user:pass@host:8888?sqlTimeZone=UTC`. `druid://`
    /// (or `http://`) is plain HTTP, on port 8888 by default; `druids://`
    /// (or `https://`) is HTTPS, on port 8281 by default. The client's
    /// options are `tls` (`true`, `false`, or `insecure` to skip checking
    /// the certificate), `tls_ca`, `kerberos_service` (`HTTP` for a
    /// Kerberos login), `kerberos_principal`, `connect_timeout`, `read_timeout`,
    /// `max_response_size`, `max_row_size` and the pool's; every other
    /// option is a query context entry, `true`, `false` and integers sent
    /// as such.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as druid://"))?;
        let mut c = Config::new();
        match scheme.to_ascii_lowercase().as_str() {
            "druid" | "http" => {}
            "druids" | "https" => c.tls = Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        }
        let decode = |s: &str, plus| {
            percent_decode(s, plus).map(|c| c.into_owned()).map_err(|_| Error::Config("a malformed escape"))
        };
        let rest = rest.split_once('#').map_or(rest, |(r, _)| r);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        if !path.is_empty() {
            return Err(Error::Config("a Druid URL has no path"));
        }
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
        let host = decode(host, false)?;
        if host.is_empty() || !host.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-:".contains(&b)) {
            return Err(Error::Config("an invalid host"));
        }
        c.host = host;
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            match k.as_str() {
                "tls" | "ssl" => {
                    c.tls = match v.as_str() {
                        "true" | "1" => Tls::Verify,
                        "false" | "0" => Tls::Off,
                        "insecure" => Tls::Insecure,
                        _ => return Err(Error::Config("tls is true, false or insecure")),
                    }
                }
                "tls_ca" | "sslrootcert" => c.tls_ca = Some(PathBuf::from(v)),
                "kerberos_service" => c.kerberos_service = v,
                "kerberos_principal" => c.kerberos_principal = v,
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
                "max_row_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_row_size"))?;
                    c.max_row(n);
                }
                "pool_max_conns" | "pool_min_conns" | "pool_max_conn_lifetime" | "pool_max_conn_idle_time" => {}
                "sqlQueryId" => return Err(Error::Config("the client sets each query's sqlQueryId")),
                "" => return Err(Error::Config("an option with no name")),
                _ => {
                    c.context(&k, &v);
                }
            }
        }
        c.port = match port {
            Some(p) => p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?,
            None if c.tls == Tls::Off => 8888,
            None => 8281,
        };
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
            "druid://ada:p%40ss@h.example?sqlTimeZone=America%2FNew_York&useCache=false&priority=-5".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.tls), ("h.example", 8888, Tls::Off));
        assert_eq!((c.user.as_str(), c.password.as_str()), ("ada", "p@ss"));
        assert_eq!(
            c.context,
            [
                ("sqlTimeZone".into(), "\"America/New_York\"".into()),
                ("useCache".into(), "false".into()),
                ("priority".into(), "-5".into())
            ]
        );
        let c: Config = "druids://[::1]?read_timeout=5s&max_row_size=4096".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.tls), ("::1", 8281, Tls::Verify));
        assert_eq!((c.read_timeout, c.max_row), (Duration::from_secs(5), 4096));
        let c: Config = "http://h:8082?tls=insecure".parse().unwrap();
        assert_eq!((c.port, c.tls), (8082, Tls::Insecure));
        for bad in [
            "mysql://h",
            "h:8888",
            "druid://h:x",
            "druid://h:0",
            "druid://h/x",
            "druid://h?tls=maybe",
            "druid://h?sqlQueryId=x",
            "druid://h?read_timeout=0",
            "druid://h?=1",
            "druid://%zz@h",
            "druid://a,b",
            "druid://a%0d%0a",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
