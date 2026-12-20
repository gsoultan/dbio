//! Connection settings and their parsing.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// Whether the connection runs over TLS (the server's `tcp_port_secure`,
/// 9440 by default), and what of the server's certificate is checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Tls {
    /// No TLS.
    #[default]
    Off,
    /// TLS, the certificate checked against the roots and the host name.
    Verify,
    /// TLS, the certificate checked against the roots but not the name.
    VerifyCa,
    /// TLS to whoever answers: encrypted, nothing verified.
    Insecure,
}

/// The largest block read from the server unless set: 1 GiB.
pub const DEFAULT_MAX_BLOCK_SIZE: usize = 1 << 30;

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL with `str::parse`:
///
/// ```text
/// clickhouse://user:password@host:9000/database?compress=lz4&max_execution_time=60
/// ```
///
/// A query parameter the driver does not know is a setting sent with every
/// query, such as `max_execution_time=60`. `Debug` never prints the
/// password.
#[derive(Clone)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) database: String,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) tls: Tls,
    pub(crate) tls_ca: Option<PathBuf>,
    pub(crate) tls_server_name: String,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) compress: bool,
    pub(crate) settings: Vec<(String, String)>,
    pub(crate) max_block_size: usize,
    pub(crate) insert_block_rows: usize,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("tls", &self.tls)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("compress", &self.compress)
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

impl Config {
    /// Defaults: `localhost:9000`, user `default` with no password, the
    /// user's default database, no TLS, no compression.
    pub fn new() -> Self {
        Self {
            host: "localhost".into(),
            port: 9000,
            database: String::new(),
            user: "default".into(),
            password: String::new(),
            tls: Tls::Off,
            tls_ca: None,
            tls_server_name: String::new(),
            // A host that never answers cannot hang the caller.
            connect_timeout: Some(Duration::from_secs(15)),
            io_timeout: None,
            compress: false,
            settings: Vec::new(),
            max_block_size: DEFAULT_MAX_BLOCK_SIZE,
            insert_block_rows: 1 << 20,
        }
    }

    /// The server's host and native port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.trim_start_matches('[').trim_end_matches(']').into();
        self.port = port;
        self
    }
    /// The database queries run in; the user's default unless set.
    pub fn database(&mut self, database: &str) -> &mut Self {
        self.database = database.into();
        self
    }
    /// The user.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = user.into();
        self
    }
    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = password.into();
        self
    }
    /// TLS (with the `tls` feature).
    pub fn tls(&mut self, tls: Tls) -> &mut Self {
        self.tls = tls;
        self
    }
    /// A PEM file of root certificates to verify the server against, in
    /// place of the Mozilla roots.
    pub fn tls_ca(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.tls_ca = Some(path.into());
        self
    }
    /// The name the server's certificate is checked against; the host
    /// unless set.
    pub fn tls_server_name(&mut self, name: &str) -> &mut Self {
        self.tls_server_name = name.into();
        self
    }
    /// How long the connect and login may take: 15 seconds unless set.
    pub fn connect_timeout(&mut self, d: Duration) -> &mut Self {
        self.connect_timeout = Some(d);
        self
    }
    /// How long one read or write on the socket may block; `None` waits for
    /// ever. A timeout closes the connection.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }
    /// Whether blocks travel compressed with LZ4: less on the network, more
    /// on the CPU of both sides. Off unless set.
    pub fn compress(&mut self, on: bool) -> &mut Self {
        self.compress = on;
        if !on {
            self.settings.retain(|(n, _)| n != "network_compression_method");
        }
        self
    }
    /// Compression on, the server's blocks in ZSTD, which packs tighter
    /// than LZ4 for more CPU: for a slow link. The driver's own blocks, an
    /// insert's, still go in LZ4, which the server reads as well.
    pub fn compress_zstd(&mut self) -> &mut Self {
        self.compress = true;
        self.setting("network_compression_method", "ZSTD")
    }
    /// A setting sent with every query, such as `max_execution_time`.
    pub fn setting(&mut self, name: &str, value: &str) -> &mut Self {
        match self.settings.iter_mut().find(|(n, _)| n == name) {
            Some(s) => s.1 = value.into(),
            None => self.settings.push((name.into(), value.into())),
        }
        self
    }
    /// The largest block read from the server: 1 GiB unless set. It
    /// bounds the memory a hostile server can make the driver take.
    pub fn max_block_size(&mut self, n: usize) -> &mut Self {
        self.max_block_size = n.clamp(1 << 16, u32::MAX as usize);
        self
    }
    /// How many rows an insert gathers into one block before it sends it:
    /// 1,048,576 unless set. ClickHouse writes each block as one part, so
    /// fewer, larger blocks are better for it.
    pub fn insert_block_rows(&mut self, n: usize) -> &mut Self {
        self.insert_block_rows = n.max(1);
        self
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let secs = |v: &str| -> Result<Option<Duration>> {
            let v = v.trim_end_matches('s');
            let d = v.parse::<u64>().map_err(|_| Error::Config("a timeout is not a number of seconds"))?;
            Ok((d != 0).then(|| Duration::from_secs(d)))
        };
        let number = |v: &str| v.parse::<usize>().map_err(|_| Error::Config("a setting is not a number"));
        match key {
            "tls" | "secure" | "ssl" => {
                self.tls = match value.to_ascii_lowercase().as_str() {
                    "" | "false" | "0" | "off" | "disable" => Tls::Off,
                    "true" | "1" | "on" | "require" | "verify" | "verify-full" => Tls::Verify,
                    "verify-ca" | "verify_ca" => Tls::VerifyCa,
                    "insecure" | "skip-verify" => Tls::Insecure,
                    _ => return Err(Error::Config("unknown tls setting")),
                }
            }
            "skip_verify" => {
                if matches!(value, "true" | "1") {
                    self.tls = Tls::Insecure;
                }
            }
            "tls_ca" | "sslrootcert" => self.tls_ca = Some(value.into()),
            "tls_server_name" => self.tls_server_name = value.into(),
            "connect_timeout" | "dial_timeout" => self.connect_timeout = secs(value)?,
            "io_timeout" | "read_timeout" => self.io_timeout = secs(value)?,
            "compress" => match value.to_ascii_lowercase().as_str() {
                "true" | "1" | "lz4" => {
                    self.compress(true);
                }
                "zstd" => {
                    self.compress_zstd();
                }
                "false" | "0" | "none" | "" => {
                    self.compress(false);
                }
                _ => return Err(Error::Config("compress is lz4, zstd or none")),
            },
            "username" | "user" => self.user = value.into(),
            "password" => self.password = value.into(),
            "database" => self.database = value.into(),
            "max_block_size_bytes" => self.max_block_size = number(value)?.clamp(1 << 16, u32::MAX as usize),
            "insert_block_rows" => self.insert_block_rows = number(value)?.max(1),
            // Pool settings, read by whatever builds the pool, and
            // clickhouse-go's, which mean nothing here.
            k if k.starts_with("pool_") => {}
            "debug"
            | "block_buffer_size"
            | "max_compression_buffer"
            | "client_info_product"
            | "max_open_conns"
            | "max_idle_conns"
            | "conn_max_lifetime"
            | "connection_open_strategy" => {}
            "network_compression_method" => {
                if value.eq_ignore_ascii_case("zstd") {
                    self.compress_zstd();
                } else if !value.eq_ignore_ascii_case("lz4") {
                    return Err(Error::Config("the driver compresses with lz4 or zstd"));
                }
            }
            k => {
                if k.is_empty() || !k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                    return Err(Error::Config("a setting's name is letters, digits and _"));
                }
                self.setting(k, value);
            }
        }
        Ok(())
    }

    fn parse_url(rest: &str) -> Result<Self> {
        let mut cfg = Config::new();
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let host = match authority.rsplit_once('@') {
            Some((userinfo, host)) => {
                let (user, pass) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                if !user.is_empty() {
                    cfg.user = dec(user)?.into_owned();
                }
                cfg.password = dec(pass)?.into_owned();
                host
            }
            None => authority,
        };
        cfg.database = dec(path.trim_matches('/'))?.into_owned();
        let mut port = None;
        if !host.is_empty() {
            let (h, p) = split_host_port(host)?;
            cfg.host(&dec(h)?, 9000);
            port = p;
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            cfg.set(&k, &v)?;
        }
        cfg.port = port.unwrap_or(if cfg.tls == Tls::Off { 9000 } else { 9440 });
        Ok(cfg)
    }
}

fn dec(v: &str) -> Result<std::borrow::Cow<'_, str>> {
    percent_decode(v, false).map_err(|_| Error::Config("bad percent-encoding"))
}

impl std::str::FromStr for Config {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.strip_prefix("clickhouse://").or_else(|| s.strip_prefix("tcp://")) {
            Some(rest) => Self::parse_url(rest),
            None => Err(Error::Config("a ClickHouse URL starts with clickhouse://")),
        }
    }
}

fn split_host_port(s: &str) -> Result<(&str, Option<u16>)> {
    let parse = |p: &str| p.parse::<u16>().map(Some).map_err(|_| Error::Config("port is not a number"));
    if let Some(rest) = s.strip_prefix('[') {
        let (h, after) = rest.split_once(']').ok_or_else(|| Error::Config("unclosed [ in host"))?;
        return match after.strip_prefix(':') {
            Some(p) => Ok((h, parse(p)?)),
            None if after.is_empty() => Ok((h, None)),
            None => Err(Error::Config("junk after ] in host")),
        };
    }
    if s.contains(',') {
        return Err(Error::Config("one host per URL; give each server its own pool"));
    }
    match s.rsplit_once(':') {
        Some((h, p)) => Ok((h, parse(p)?)),
        None => Ok((s, None)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url() {
        let c: Config = "clickhouse://s%40a:p%3Ass@db1:9001/analytics?compress=lz4&max_execution_time=60&io_timeout=5s"
            .parse()
            .unwrap();
        assert_eq!(c.user, "s@a");
        assert_eq!(c.password, "p:ss");
        assert_eq!((c.host.as_str(), c.port), ("db1", 9001));
        assert_eq!(c.database, "analytics");
        assert!(c.compress);
        assert_eq!(c.io_timeout, Some(Duration::from_secs(5)));
        assert_eq!(c.settings, vec![("max_execution_time".to_string(), "60".to_string())]);
        assert!(!format!("{c:?}").contains("p:ss"));
        let c: Config = "clickhouse://[::1]?secure=true".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port, c.user.as_str()), ("::1", 9440, "default"));
        assert_eq!(c.tls, Tls::Verify);
    }

    #[test]
    fn refusals_never_quote_the_url() {
        let e = "clickhouse://u:hunter2@h/d?bad%20name=1".parse::<Config>().unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!("clickhouse://u:p@h:notaport/d".parse::<Config>().is_err());
        assert!("clickhouse://u:p@a:1,b:2/d".parse::<Config>().is_err());
        assert!("postgres://u:p@h/d".parse::<Config>().is_err());
        assert!("clickhouse://h/d?compress=brotli".parse::<Config>().is_err());
        assert!("clickhouse://h/d?network_compression_method=brotli".parse::<Config>().is_err());
        let z: Config = "clickhouse://h/d?compress=zstd".parse().unwrap();
        assert!(z.compress && z.settings.iter().any(|(k, v)| k == "network_compression_method" && v == "ZSTD"));
    }
}
