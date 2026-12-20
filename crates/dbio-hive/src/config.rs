//! Connection settings and URLs.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// HiveServer2's default port for the binary transport.
pub const DEFAULT_PORT: u16 = 10000;

/// The largest reply the driver takes by default. A broken or hostile
/// server cannot make it hold more.
pub const MAX_MESSAGE: usize = 256 << 20;

/// How many rows a fetch asks for by default.
pub const FETCH_SIZE: u32 = 10_000;

/// How the connection uses TLS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tls {
    /// No TLS (`hive://`).
    #[default]
    Off,
    /// TLS with the server's certificate checked against the trusted roots
    /// and its name (`hives://`).
    Verify,
    /// TLS without checking the certificate (`tls=insecure`): encrypted,
    /// but open to an impostor.
    Insecure,
}

/// How the client logs in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Auth {
    /// SASL PLAIN, which HiveServer2's `NONE`, `LDAP` and `CUSTOM`
    /// authentication all take; with no user, as `anonymous`. Every
    /// message after the login is framed.
    #[default]
    Plain,
    /// No SASL (`hive.server2.authentication=NOSASL`): bare Thrift.
    NoSasl,
    /// Kerberos (`hive.server2.authentication=KERBEROS`): SASL GSSAPI
    /// with the ticket in the credential cache (`kinit`), to the service
    /// principal [`Config::principal`] names. Needs the `gssapi` feature
    /// and the binary transport. Framed like PLAIN (`sasl.qop=auth`).
    Kerberos,
}

/// How the calls travel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Transport {
    /// Thrift on the socket (`hive.server2.transport.mode=binary`), the
    /// default.
    #[default]
    Binary,
    /// Each call an HTTP POST to the server's path
    /// (`hive.server2.transport.mode=http`), for Knox and cloud gateways:
    /// the login in a Basic `Authorization` header, the server's session
    /// cookie sent back, the calls of one write sent as pipelined requests
    /// on one kept-alive connection.
    Http,
}

/// HiveServer2's default port for the HTTP transport.
pub const DEFAULT_HTTP_PORT: u16 = 10001;

/// How a connection is made and how its session starts.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) auth: Auth,
    pub(crate) database: String,
    pub(crate) settings: Vec<(String, String)>,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) max_message: usize,
    pub(crate) fetch_size: u32,
    pub(crate) query_timeout: Option<Duration>,
    pub(crate) transport: Transport,
    pub(crate) http_path: String,
    pub(crate) http_headers: Vec<(String, String)>,
    pub(crate) principal: String,
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// `localhost:10000`, SASL PLAIN as `anonymous`, the `default` database,
    /// a 30-second connect timeout.
    pub fn new() -> Self {
        Config {
            host: "localhost".into(),
            port: DEFAULT_PORT,
            user: String::new(),
            password: String::new(),
            auth: Auth::Plain,
            database: String::new(),
            settings: Vec::new(),
            tls: Tls::Off,
            tls_ca: None,
            connect_timeout: Some(Duration::from_secs(30)),
            io_timeout: None,
            max_message: MAX_MESSAGE,
            fetch_size: FETCH_SIZE,
            query_timeout: None,
            transport: Transport::Binary,
            http_path: "cliservice".into(),
            http_headers: Vec::new(),
            principal: String::new(),
        }
    }

    /// The server.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.into();
        self.port = port;
        self
    }

    /// The login; an empty user logs in as `anonymous`.
    pub fn user(&mut self, user: &str, password: &str) -> &mut Self {
        self.user = user.into();
        self.password = password.into();
        self
    }

    /// How the client logs in.
    pub fn auth(&mut self, auth: Auth) -> &mut Self {
        self.auth = auth;
        self
    }

    /// The server's Kerberos principal, as `hive.server2.authentication.
    /// kerberos.principal` names it (`hive/_HOST@REALM`; `_HOST` becomes
    /// the host connected to). Empty, the default, is `hive/<host>` in the
    /// default realm. Setting one sets [`Auth::Kerberos`].
    pub fn principal(&mut self, principal: &str) -> &mut Self {
        self.principal = principal.into();
        self.auth = Auth::Kerberos;
        self
    }

    /// The Kerberos service principal for this server.
    #[cfg_attr(not(feature = "gssapi"), allow(dead_code))]
    pub(crate) fn service_principal(&self) -> String {
        if self.principal.is_empty() {
            return format!("hive/{}", self.host);
        }
        self.principal.replace("_HOST", &self.host)
    }

    /// The database the session starts in; empty for the server's default.
    pub fn database(&mut self, database: &str) -> &mut Self {
        self.database = database.into();
        self
    }

    /// A Hive setting for the session, such as
    /// `hive.exec.dynamic.partition.mode`.
    pub fn set(&mut self, key: &str, value: &str) -> &mut Self {
        self.settings.push((key.into(), value.into()));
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

    /// How long connecting and logging in may take; `None` waits as long as
    /// the system does.
    pub fn connect_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.connect_timeout = d;
        self
    }

    /// How long a read or a write may wait once connected; `None` (the
    /// default) waits for as long as a statement runs.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }

    /// The largest reply taken, in bytes.
    pub fn max_message(&mut self, n: usize) -> &mut Self {
        // Offsets into a reply are kept in 32 bits.
        self.max_message = n.clamp(64, u32::MAX as usize - 16);
        self
    }

    /// How the calls travel: on the socket, or as HTTP requests.
    pub fn transport(&mut self, t: Transport) -> &mut Self {
        self.transport = t;
        self
    }

    /// The HTTP transport's path, `cliservice` by default (`httpPath`).
    pub fn http_path(&mut self, path: &str) -> &mut Self {
        self.http_path = path.trim_start_matches('/').into();
        self
    }

    /// A header sent with each request of the HTTP transport, such as a
    /// gateway's token.
    pub fn http_header(&mut self, name: &str, value: &str) -> &mut Self {
        self.http_headers.push((name.into(), value.into()));
        self
    }

    /// How long the server lets each statement run before it cancels it
    /// (`queryTimeout`, Hive 2.3 on), in whole seconds; `None` (the
    /// default) for no limit. The URL option is `query_timeout`.
    pub fn query_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.query_timeout = d.filter(|d| !d.is_zero());
        self
    }

    /// How many rows each fetch asks for.
    pub fn fetch_size(&mut self, n: u32) -> &mut Self {
        self.fetch_size = n.clamp(1, i32::MAX as u32);
        self
    }
}

impl std::str::FromStr for Config {
    type Err = Error;

    /// Parses `hive://user:pass@host:10000/db?auth=NOSASL&fetch_size=5000`.
    /// `hive2://` and `spark://` are the same; `hives://` is TLS. The
    /// options are `auth` (`PLAIN`, `NONE`, `LDAP`, `CUSTOM` or `NOSASL`),
    /// `transport` (`binary` or `http`, whose port is 10001 unless the URL
    /// gives one), `http_path`, `query_timeout`, `fetch_size`, `max_message_size`, `connect_timeout`, `timeout`, `tls`
    /// (`true`, or `insecure` to skip checking the certificate), `tls_ca`
    /// and the pool's; any other is a Hive setting for the session.
    fn from_str(url: &str) -> Result<Self> {
        let (scheme, rest) = url.split_once("://").ok_or(Error::Config("a URL needs a scheme, such as hive://"))?;
        let mut c = Config::new();
        match scheme.to_ascii_lowercase().as_str() {
            "hive" | "hive2" | "spark" => {}
            "hives" => c.tls = Tls::Verify,
            _ => return Err(Error::Config("an unknown scheme")),
        }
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
        if host.is_empty() || host.contains(['/', ' ', ',']) {
            return Err(Error::Config("an invalid host"));
        }
        c.port = match port {
            Some(p) => p.parse().ok().filter(|&p| p != 0).ok_or(Error::Config("an invalid port"))?,
            None => DEFAULT_PORT,
        };
        c.host = decode(host, false)?;
        c.database = decode(path.trim_matches('/'), false)?;
        if c.database.contains('/') {
            return Err(Error::Config("the path is the database"));
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode(k, true)?;
            let v = decode(v, true)?;
            match k.as_str() {
                "auth" => {
                    c.auth = match v.to_ascii_uppercase().as_str() {
                        "PLAIN" | "NONE" | "LDAP" | "CUSTOM" => Auth::Plain,
                        "NOSASL" => Auth::NoSasl,
                        "KERBEROS" | "GSSAPI" => Auth::Kerberos,
                        _ => return Err(Error::Config("auth is PLAIN, NOSASL or KERBEROS")),
                    }
                }
                "transport" | "transportMode" | "transport_mode" => {
                    c.transport = match v.to_ascii_lowercase().as_str() {
                        "binary" => Transport::Binary,
                        "http" => Transport::Http,
                        _ => return Err(Error::Config("the transport is binary or http")),
                    };
                    if c.transport == Transport::Http && port.is_none() {
                        c.port = DEFAULT_HTTP_PORT;
                    }
                }
                // As the Hive JDBC URL gives it: `principal=hive/_HOST@REALM`
                // is a Kerberos login.
                "principal" => {
                    c.principal(&v);
                }
                "httpPath" | "http_path" => {
                    c.http_path(&v);
                }
                "query_timeout" => {
                    c.query_timeout(Some(duration(&v)?));
                }
                "fetch_size" => {
                    let n: u32 = v.parse().ok().filter(|&n| n > 0).ok_or(Error::Config("an invalid fetch_size"))?;
                    c.fetch_size(n);
                }
                "connect_timeout" => c.connect_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "timeout" | "io_timeout" => c.io_timeout = Some(duration(&v)?).filter(|d| !d.is_zero()),
                "max_message_size" => {
                    let n: usize = v.parse().map_err(|_| Error::Config("an invalid max_message_size"))?;
                    c.max_message(n);
                }
                "tls" | "ssl" => match v.as_str() {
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
                _ => {
                    if k.is_empty() || k.contains([' ', '\r', '\n']) {
                        return Err(Error::Config("an invalid setting name"));
                    }
                    c.settings.push((k, v));
                }
            }
        }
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
        let c: Config = "hives://ada:p%40ss@h.example:10001/sales?timeout=5s&hive.exec.parallel=true".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port), ("h.example", 10001));
        assert_eq!((c.user.as_str(), c.password.as_str()), ("ada", "p@ss"));
        assert_eq!(c.database, "sales");
        assert_eq!(c.tls, Tls::Verify);
        assert_eq!(c.io_timeout, Some(Duration::from_secs(5)));
        assert_eq!(c.settings, [("hive.exec.parallel".to_string(), "true".to_string())]);
        let c: Config = "spark://[::1]?auth=nosasl&fetch_size=7&max_message_size=1000".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.auth), ("::1", DEFAULT_PORT, Auth::NoSasl));
        assert_eq!((c.fetch_size, c.max_message, c.database.as_str()), (7, 1000, ""));
        let c: Config = "hive://hs2.example.com/d?principal=hive/_HOST@EX.COM".parse().unwrap();
        assert_eq!((c.auth, c.service_principal().as_str()), (Auth::Kerberos, "hive/hs2.example.com@EX.COM"));
        let c: Config = "hive://h/d?auth=KERBEROS".parse().unwrap();
        assert_eq!((c.auth, c.service_principal().as_str()), (Auth::Kerberos, "hive/h"));
        let c: Config = "hive://h/db?transport=http&httpPath=%2Fgw%2Fcliservice&query_timeout=30s".parse().unwrap();
        assert_eq!((c.transport, c.port, c.http_path.as_str()), (Transport::Http, DEFAULT_HTTP_PORT, "gw/cliservice"));
        assert_eq!(c.query_timeout, Some(Duration::from_secs(30)));
        let c: Config = "hive://h:443/db?transportMode=HTTP".parse().unwrap();
        assert_eq!((c.transport, c.port), (Transport::Http, 443));
        for bad in [
            "http://h",
            "h:10000",
            "hive://h:x",
            "hive://h:0",
            "hive://h/a/b",
            "hive://h?auth=ntlm",
            "hive://h?transport=smoke",
            "hive://h?tls=maybe",
            "hive://h?fetch_size=0",
            "hive://%zz@h",
            "hive://a,b",
            "hive://h?a%20b=1",
        ] {
            assert!(bad.parse::<Config>().is_err(), "{bad}");
        }
    }
}
