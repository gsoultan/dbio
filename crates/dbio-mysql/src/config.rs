//! Connection settings and their parsing.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// Whether and how TLS is used, named as in the `mysql` client's `--ssl-mode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SslMode {
    /// Never.
    Disabled,
    /// TLS when the build has it and the server offers it, plain otherwise.
    #[default]
    Preferred,
    /// TLS or fail, without checking the server's certificate, unless a
    /// root certificate is given, which makes it `VerifyCa`.
    Required,
    /// TLS, with a certificate that chains to a trusted root.
    VerifyCa,
    /// TLS, with a certificate that chains to a trusted root and names the host.
    VerifyIdentity,
}

/// Where a server listens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Host {
    /// A host name or address, with its port.
    Tcp(String, u16),
    /// The path of a Unix socket.
    Unix(PathBuf),
}

/// A compression algorithm of the compressed protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    /// zlib, which every MySQL and MariaDB server has.
    Zlib,
    /// zstd, at the level given (1 to 22) for what the server sends.
    Zstd(u8),
}

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL (`mysql://user:pass@host:3306/db?...`) or a Go
/// DSN (`user:pass@tcp(host:3306)/db?...`) with `str::parse`.
///
/// `Debug` never prints the password.
#[derive(Clone)]
pub struct Config {
    pub(crate) host: Host,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) database: Option<String>,
    pub(crate) collation: u8,
    pub(crate) ssl_mode: SslMode,
    pub(crate) ssl_ca: Option<PathBuf>,
    pub(crate) ssl_cert: Option<PathBuf>,
    pub(crate) ssl_key: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) statement_cache_capacity: usize,
    pub(crate) allow_cleartext_passwords: bool,
    pub(crate) allow_public_key_retrieval: bool,
    pub(crate) server_public_key: Option<PathBuf>,
    pub(crate) found_rows: bool,
    pub(crate) optional_metadata: bool,
    pub(crate) attributes: Vec<(String, String)>,
    pub(crate) compress: Option<Compression>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("database", &self.database)
            .field("ssl_mode", &self.ssl_mode)
            .field("connect_timeout", &self.connect_timeout)
            .field("statement_cache_capacity", &self.statement_cache_capacity)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// The statement cache's default size.
pub const DEFAULT_STATEMENT_CACHE: usize = 64;

/// `utf8mb4_general_ci`, which MySQL and MariaDB both know.
const UTF8MB4_GENERAL_CI: u8 = 45;

impl Config {
    /// Defaults: `localhost:3306`, the user `root`, no password, no database.
    pub fn new() -> Self {
        Self {
            host: Host::Tcp("localhost".into(), 3306),
            user: "root".into(),
            password: String::new(),
            database: None,
            collation: UTF8MB4_GENERAL_CI,
            ssl_mode: SslMode::Preferred,
            ssl_ca: None,
            ssl_cert: None,
            ssl_key: None,
            // A host that never answers cannot hang the caller.
            connect_timeout: Some(Duration::from_secs(10)),
            io_timeout: None,
            statement_cache_capacity: DEFAULT_STATEMENT_CACHE,
            allow_cleartext_passwords: false,
            allow_public_key_retrieval: false,
            server_public_key: None,
            found_rows: false,
            optional_metadata: false,
            attributes: Vec::new(),
            compress: None,
        }
    }

    /// The server's host and port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = Host::Tcp(host.trim_start_matches('[').trim_end_matches(']').into(), port);
        self
    }
    /// A Unix socket in place of a host.
    pub fn socket(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.host = Host::Unix(path.into());
        self
    }
    /// The user name.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = user.into();
        self
    }
    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = password.into();
        self
    }
    /// The default database.
    pub fn database(&mut self, database: &str) -> &mut Self {
        self.database = Some(database.into());
        self
    }
    /// The connection's collation, by number; `utf8mb4_general_ci` (45) by
    /// default. Text columns are read as UTF-8 whatever it is.
    pub fn collation(&mut self, id: u8) -> &mut Self {
        self.collation = id;
        self
    }
    /// The TLS mode.
    pub fn ssl_mode(&mut self, mode: SslMode) -> &mut Self {
        self.ssl_mode = mode;
        self
    }
    /// A PEM file of root certificates to verify the server against, in
    /// place of the Mozilla roots.
    pub fn ssl_ca(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.ssl_ca = Some(path.into());
        self
    }
    /// A client certificate chain and its key, both PEM.
    pub fn ssl_client_cert(&mut self, cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> &mut Self {
        self.ssl_cert = Some(cert.into());
        self.ssl_key = Some(key.into());
        self
    }
    /// How long the connect and login may take: 10 seconds unless set, so
    /// a host that never answers cannot hang the caller.
    pub fn connect_timeout(&mut self, d: Duration) -> &mut Self {
        self.connect_timeout = Some(d);
        self
    }
    /// How long one read or write on the socket may block; `None` waits
    /// for ever. A timeout closes the connection.
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }
    /// How many server-side prepared statements the cache keeps.
    pub fn statement_cache_capacity(&mut self, n: usize) -> &mut Self {
        self.statement_cache_capacity = n.max(1);
        self
    }
    /// Lets `mysql_clear_password` send the password as it is. It is still
    /// refused unless the connection is TLS or a Unix socket.
    pub fn allow_cleartext_passwords(&mut self, yes: bool) -> &mut Self {
        self.allow_cleartext_passwords = yes;
        self
    }
    /// Lets `caching_sha2_password` ask the server for its RSA key over a
    /// connection without TLS. Whoever stands between client and server can
    /// then send their own key and read the password; give the key with
    /// [`Config::server_public_key`], or use TLS, instead where you can.
    pub fn allow_public_key_retrieval(&mut self, yes: bool) -> &mut Self {
        self.allow_public_key_retrieval = yes;
        self
    }
    /// A PEM file holding the server's RSA public key, for
    /// `caching_sha2_password`'s full login without TLS.
    pub fn server_public_key(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.server_public_key = Some(path.into());
        self
    }
    /// Makes an UPDATE report the rows it matched rather than those it changed.
    pub fn found_rows(&mut self, yes: bool) -> &mut Self {
        self.found_rows = yes;
        self
    }

    /// MySQL's optional result metadata (8.0.3 on; MariaDB has its own
    /// metadata cache, always used): a prepared statement's result columns
    /// are read once, when it is prepared, and the server leaves them out
    /// of every execution after that, saving their bytes on each one. Off
    /// by default. The session switches `resultset_metadata` itself, with a
    /// statement riding in front of the next command only when the kind of
    /// command changes (text queries and prepares take the columns,
    /// executions do not).
    ///
    /// The server no longer says when a cached statement's columns change:
    /// after DDL that changes a result's columns, call
    /// [`clear_statement_cache`](crate::Conn::clear_statement_cache) on
    /// connections that ran it.
    pub fn optional_metadata(&mut self, yes: bool) -> &mut Self {
        self.optional_metadata = yes;
        self
    }

    /// A connection attribute, which the server shows in
    /// `performance_schema.session_connect_attrs`, beside those dbio sends
    /// itself (`_client_name`, `_client_version`, `_os`, `_platform`,
    /// `_pid`). `program_name` is the one tools show.
    pub fn connection_attribute(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.attributes.push((key.into(), value.into()));
        self
    }

    /// The compressed protocol (zlib), for a slow link: the server
    /// compresses what it sends, which this client inflates; what the client
    /// sends goes as it is. It costs CPU on both ends, so leave it off on a
    /// fast network. [`compression`](Self::compression) picks zstd.
    pub fn compress(&mut self, yes: bool) -> &mut Self {
        self.compress = yes.then_some(Compression::Zlib);
        self
    }

    /// The compressed protocol with the algorithm given, or none. zstd
    /// needs MySQL 8.0.18 or newer; a server without it (MariaDB has zlib
    /// only) is asked for zlib instead.
    pub fn compression(&mut self, c: Option<Compression>) -> &mut Self {
        self.compress = c;
        self
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let flag = |v: &str| match v {
            "true" | "1" | "TRUE" | "True" => Ok(true),
            "false" | "0" | "FALSE" | "False" => Ok(false),
            _ => Err(Error::Config("expected true or false")),
        };
        let secs = |v: &str| -> Result<Option<Duration>> {
            // A bare number is seconds; Go DSNs write durations such as 5s or 500ms.
            let d = if let Some(ms) = v.strip_suffix("ms") {
                ms.parse::<u64>().map(Duration::from_millis)
            } else {
                v.trim_end_matches('s').parse::<u64>().map(Duration::from_secs)
            };
            let d = d.map_err(|_| Error::Config("a timeout is not a number"))?;
            Ok((!d.is_zero()).then_some(d))
        };
        match key {
            "ssl-mode" | "sslmode" | "ssl_mode" => {
                self.ssl_mode = match value.to_ascii_lowercase().replace('-', "_").as_str() {
                    "disabled" | "disable" | "false" => SslMode::Disabled,
                    "preferred" | "prefer" => SslMode::Preferred,
                    "required" | "require" | "true" | "skip_verify" => SslMode::Required,
                    "verify_ca" => SslMode::VerifyCa,
                    "verify_identity" | "verify_full" => SslMode::VerifyIdentity,
                    _ => return Err(Error::Config("unknown ssl-mode")),
                }
            }
            // The Go driver's spelling.
            "tls" => {
                self.ssl_mode = match value {
                    "false" => SslMode::Disabled,
                    "preferred" => SslMode::Preferred,
                    "skip-verify" => SslMode::Required,
                    "true" => SslMode::VerifyIdentity,
                    _ => return Err(Error::Config("unknown tls setting")),
                }
            }
            "ssl-ca" | "sslrootcert" | "ssl_ca" => self.ssl_ca = Some(value.into()),
            "ssl-cert" | "sslcert" | "ssl_cert" => self.ssl_cert = Some(value.into()),
            "ssl-key" | "sslkey" | "ssl_key" => self.ssl_key = Some(value.into()),
            "socket" => self.host = Host::Unix(value.into()),
            "connect-timeout" | "connect_timeout" | "timeout" => self.connect_timeout = secs(value)?,
            "io-timeout" | "io_timeout" | "readTimeout" | "writeTimeout" => self.io_timeout = secs(value)?,
            "statement-cache-capacity" | "statement_cache_capacity" => {
                let n: usize = value.parse().map_err(|_| Error::Config("statement-cache-capacity is not a number"))?;
                self.statement_cache_capacity = n.max(1);
            }
            "allow-cleartext-passwords" | "allowCleartextPasswords" => self.allow_cleartext_passwords = flag(value)?,
            "allow-public-key-retrieval" | "allowPublicKeyRetrieval" => self.allow_public_key_retrieval = flag(value)?,
            "server-public-key" | "serverPubKey" => self.server_public_key = Some(value.into()),
            "found-rows" | "clientFoundRows" => self.found_rows = flag(value)?,
            "optional-metadata" | "optional_metadata" | "optionalResultsetMetadata" => {
                self.optional_metadata = flag(value)?;
            }
            "compress" | "compression" => {
                self.compress = match value {
                    "zlib" => Some(Compression::Zlib),
                    "zstd" => Some(Compression::Zstd(3)),
                    _ => flag(value)?.then_some(Compression::Zlib),
                }
            }
            // MySQL's own names: the first algorithm of the list this
            // driver has.
            "compression-algorithms" | "compression_algorithms" => {
                self.compress = value
                    .split(',')
                    .find_map(|a| match a.trim() {
                        "zlib" => Some(Some(Compression::Zlib)),
                        "zstd" => Some(Some(Compression::Zstd(3))),
                        "uncompressed" => Some(None),
                        _ => None,
                    })
                    .flatten();
            }
            "zstd-compression-level" | "zstd_compression_level" | "zstd-level" => {
                let l: u8 = value.parse().map_err(|_| Error::Config("zstd-compression-level is not a number"))?;
                if !(1..=22).contains(&l) {
                    return Err(Error::Config("zstd-compression-level is 1 to 22"));
                }
                if let Some(Compression::Zstd(x)) = &mut self.compress {
                    *x = l;
                } else {
                    self.compress = Some(Compression::Zstd(l));
                }
            }
            // key:value pairs separated by commas, as the Go driver has them.
            "connection-attributes" | "connectionAttributes" => {
                for pair in value.split(',').filter(|p| !p.is_empty()) {
                    let (k, v) = pair.split_once(':').ok_or(Error::Config("a connection attribute is key:value"))?;
                    self.connection_attribute(k.trim(), v.trim());
                }
            }
            "collation" => {
                self.collation = match value {
                    "utf8mb4_general_ci" => 45,
                    "utf8mb4_bin" => 46,
                    "utf8mb4_unicode_ci" => 224,
                    "utf8mb4_0900_ai_ci" => 255,
                    "utf8_general_ci" | "utf8mb3_general_ci" => 33,
                    "binary" => 63,
                    n => n.parse().map_err(|_| Error::Config("unknown collation"))?,
                }
            }
            // Accepted so that DSNs written for other drivers parse, and ignored:
            // dbio always reads temporals as values and text as UTF-8.
            "charset" | "parseTime" | "loc" | "interpolateParams" | "maxAllowedPacket" => {}
            _ => return Err(Error::Config("unknown connection setting")),
        }
        Ok(())
    }

    fn apply_query(&mut self, query: &str) -> Result<()> {
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            self.set(&k, &v)?;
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
                cfg.user = dec(user)?.into_owned();
                cfg.password = dec(pass)?.into_owned();
                host
            }
            None => authority,
        };
        if !host.is_empty() {
            let (h, p) = split_host_port(host)?;
            cfg.host(&dec(h)?, p.unwrap_or(3306));
        }
        if !path.is_empty() {
            cfg.database = Some(dec(path)?.into_owned());
        }
        cfg.apply_query(query)?;
        Ok(cfg)
    }

    /// `[user[:password]@][net[(addr)]]/dbname[?param=value&...]`, as the Go
    /// driver writes it. The password may hold `@` and `:`; it ends at the
    /// last `@`.
    fn parse_dsn(s: &str) -> Result<Self> {
        let mut cfg = Config::new();
        let slash = s.rfind('/').ok_or_else(|| Error::Config("a DSN needs a /dbname part, even an empty one"))?;
        let (head, tail) = s.split_at(slash);
        let tail = tail.strip_prefix('/').unwrap_or(tail);
        let (db, query) = tail.split_once('?').unwrap_or((tail, ""));
        if !db.is_empty() {
            cfg.database = Some(db.into());
        }
        let addr = match head.rsplit_once('@') {
            Some((userinfo, addr)) => {
                let (user, pass) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                cfg.user = user.into();
                cfg.password = pass.into();
                addr
            }
            None => head,
        };
        if !addr.is_empty() {
            let (net, inner) = match addr.split_once('(') {
                Some((net, rest)) => (net, rest.strip_suffix(')').ok_or(Error::Config("unclosed ( in DSN"))?),
                None => (addr, ""),
            };
            match net {
                "tcp" | "tcp4" | "tcp6" => {
                    if !inner.is_empty() {
                        let (h, p) = split_host_port(inner)?;
                        cfg.host(h, p.unwrap_or(3306));
                    }
                }
                "unix" => cfg.host = Host::Unix(inner.into()),
                _ => return Err(Error::Config("unknown network in DSN")),
            }
        }
        cfg.apply_query(query)?;
        Ok(cfg)
    }
}

fn dec(v: &str) -> Result<std::borrow::Cow<'_, str>> {
    percent_decode(v, false).map_err(|_| Error::Config("bad percent-encoding"))
}

impl std::str::FromStr for Config {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.strip_prefix("mysql://").or_else(|| s.strip_prefix("mariadb://")) {
            Some(rest) => Self::parse_url(rest),
            None => Self::parse_dsn(s),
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
        let c: Config =
            "mysql://al%40ice:p%3Ass@db1:3307/app?ssl-mode=disabled&statement-cache-capacity=8".parse().unwrap();
        assert_eq!(c.user, "al@ice");
        assert_eq!(c.password, "p:ss");
        assert_eq!(c.host, Host::Tcp("db1".into(), 3307));
        assert_eq!(c.database.as_deref(), Some("app"));
        assert_eq!(c.ssl_mode, SslMode::Disabled);
        assert_eq!(c.statement_cache_capacity, 8);
        assert!(!format!("{c:?}").contains("p:ss"));
    }

    #[test]
    fn go_dsn() {
        let c: Config =
            "bench:p@ss:w@tcp(127.0.0.1:3306)/dbio_test?parseTime=true&tls=skip-verify&timeout=5s".parse().unwrap();
        assert_eq!(c.user, "bench");
        assert_eq!(c.password, "p@ss:w");
        assert_eq!(c.host, Host::Tcp("127.0.0.1".into(), 3306));
        assert_eq!(c.database.as_deref(), Some("dbio_test"));
        assert_eq!(c.ssl_mode, SslMode::Required);
        assert_eq!(c.connect_timeout, Some(Duration::from_secs(5)));
        let c: Config = "root@unix(/run/mysqld/mysqld.sock)/".parse().unwrap();
        assert_eq!(c.host, Host::Unix("/run/mysqld/mysqld.sock".into()));
        assert_eq!(c.database, None);
    }

    #[test]
    fn refusals_never_quote_the_string() {
        let e = "mysql://u:hunter2@h/d?bogus=1".parse::<Config>().unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!("mysql://u:p@h:notaport/d".parse::<Config>().is_err());
        assert!("u:hunter2@tcp(h".parse::<Config>().is_err());
    }
}
