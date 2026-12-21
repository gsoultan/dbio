//! Connection settings and their parsing.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::time::Duration;

/// Whether and how TLS is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SslMode {
    /// Never.
    Disable,
    /// TLS when the build has it and the server offers it, plain otherwise.
    #[default]
    Prefer,
    /// TLS or fail, without checking the server's certificate, unless a
    /// root certificate is given, which makes it `VerifyCa` as in libpq.
    Require,
    /// TLS, with a certificate that chains to a trusted root.
    VerifyCa,
    /// TLS, with a certificate that chains to a trusted root and names the host.
    VerifyFull,
}

/// A protocol version as libpq names it: `3.0`, `3.2` or `latest`.
fn protocol_minor(v: &str) -> Result<u16> {
    match v {
        "3.0" => Ok(0),
        "3.2" | "latest" => Ok(2),
        _ => Err(Error::Config("a protocol version is 3.0, 3.2 or latest")),
    }
}

/// SCRAM channel binding: libpq's `channel_binding`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ChannelBinding {
    /// Never bind.
    Disable,
    /// Bind (SCRAM-SHA-256-PLUS) when the connection has TLS and the
    /// server offers it.
    #[default]
    Prefer,
    /// Bind or fail: the login must be SCRAM-SHA-256-PLUS over TLS, which
    /// proves the server holds its certificate's key even when the
    /// certificate is not checked.
    Require,
}

/// Which server of several a connection takes: libpq's
/// `target_session_attrs`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum TargetSessionAttrs {
    /// The first that answers.
    #[default]
    Any,
    /// One whose sessions can write: not a standby, and
    /// `default_transaction_read_only` off.
    ReadWrite,
    /// One whose sessions are read-only: a standby, or
    /// `default_transaction_read_only` on.
    ReadOnly,
    /// One that is not in recovery.
    Primary,
    /// One in recovery.
    Standby,
    /// A standby if there is one, else any.
    PreferStandby,
}

/// Where a server listens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Host {
    /// A host name or address, with its port.
    Tcp(String, u16),
    /// A Unix socket directory and the port that names its socket file.
    Unix(std::path::PathBuf, u16),
}

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL (`postgres://user:pass@host:5432/db?...`) or a
/// libpq key=value string with `str::parse`.
///
/// `Debug` never prints the password.
#[derive(Clone)]
pub struct Config {
    pub(crate) hosts: Vec<Host>,
    pub(crate) user: String,
    pub(crate) password: Option<String>,
    pub(crate) dbname: Option<String>,
    pub(crate) application_name: Option<String>,
    pub(crate) options: Option<String>,
    pub(crate) replication: bool,
    pub(crate) physical_replication: bool,
    pub(crate) ssl_mode: SslMode,
    pub(crate) channel_binding: ChannelBinding,
    pub(crate) ssl_root_cert: Option<std::path::PathBuf>,
    pub(crate) ssl_cert: Option<std::path::PathBuf>,
    pub(crate) ssl_key: Option<std::path::PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) statement_cache_capacity: usize,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) target: TargetSessionAttrs,
    pub(crate) load_balance: bool,
    /// The Kerberos service name: the server's principal is
    /// `krbsrvname/host`.
    pub(crate) krb_srv_name: String,
    /// A bearer token for an OAUTHBEARER login (PostgreSQL 18).
    pub(crate) oauth_token: Option<String>,
    /// The protocol's minor versions: the newest asked for, the oldest
    /// taken (libpq's `max_protocol_version`, `min_protocol_version`).
    pub(crate) max_protocol: u16,
    pub(crate) min_protocol: u16,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("hosts", &self.hosts)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("oauth_token", &self.oauth_token.as_ref().map(|_| "<redacted>"))
            .field("dbname", &self.dbname)
            .field("application_name", &self.application_name)
            .field("ssl_mode", &self.ssl_mode)
            .field("connect_timeout", &self.connect_timeout)
            .field("statement_cache_capacity", &self.statement_cache_capacity)
            .field("target_session_attrs", &self.target)
            .field("load_balance_hosts", &self.load_balance)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// The statement cache's default size, as in caduceus and pgx.
pub const DEFAULT_STATEMENT_CACHE: usize = 64;

/// The bound on connect and login when none is set.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

impl Config {
    /// Defaults: `localhost:5432`, the user from `PGUSER` or `USER`, the
    /// password from `PGPASSWORD`, the database from `PGDATABASE`.
    pub fn new() -> Self {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let port = env("PGPORT").and_then(|p| p.parse().ok()).unwrap_or(5432);
        let host = env("PGHOST").unwrap_or_else(|| "localhost".into());
        Self {
            hosts: vec![host_of(&host, port)],
            user: env("PGUSER").or_else(|| env("USER")).unwrap_or_else(|| "postgres".into()),
            password: env("PGPASSWORD"),
            dbname: env("PGDATABASE"),
            application_name: env("PGAPPNAME"),
            options: env("PGOPTIONS"),
            replication: false,
            physical_replication: false,
            ssl_mode: match env("PGSSLMODE").as_deref() {
                Some("disable" | "allow") => SslMode::Disable,
                Some("require") => SslMode::Require,
                Some("verify-ca") => SslMode::VerifyCa,
                Some("verify-full") => SslMode::VerifyFull,
                _ => SslMode::Prefer,
            },
            channel_binding: match env("PGCHANNELBINDING").as_deref() {
                Some("disable") => ChannelBinding::Disable,
                Some("require") => ChannelBinding::Require,
                _ => ChannelBinding::Prefer,
            },
            ssl_root_cert: env("PGSSLROOTCERT").map(Into::into),
            ssl_cert: env("PGSSLCERT").map(Into::into),
            ssl_key: env("PGSSLKEY").map(Into::into),
            connect_timeout: env("PGCONNECT_TIMEOUT")
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|&s| s > 0)
                .map(Duration::from_secs)
                .or(Some(DEFAULT_CONNECT_TIMEOUT)),
            statement_cache_capacity: DEFAULT_STATEMENT_CACHE,
            io_timeout: None,
            target: env("PGTARGETSESSIONATTRS").and_then(|v| parse_target(&v)).unwrap_or_default(),
            load_balance: env("PGLOADBALANCEHOSTS").as_deref() == Some("random"),
            krb_srv_name: env("PGKRBSRVNAME").unwrap_or_else(|| "postgres".into()),
            oauth_token: None,
            max_protocol: env("PGMAXPROTOCOLVERSION").and_then(|v| protocol_minor(&v).ok()).unwrap_or(0),
            min_protocol: env("PGMINPROTOCOLVERSION").and_then(|v| protocol_minor(&v).ok()).unwrap_or(0),
        }
    }

    /// Which server of the hosts to take: `target_session_attrs`. Hosts are
    /// tried in order (or shuffled, see
    /// [`load_balance_hosts`](Self::load_balance_hosts)) until one is the
    /// kind asked for.
    pub fn target_session_attrs(&mut self, t: TargetSessionAttrs) -> &mut Self {
        self.target = t;
        self
    }

    /// Tries the hosts in a random order, to spread connections over them:
    /// `load_balance_hosts=random`.
    pub fn load_balance_hosts(&mut self, on: bool) -> &mut Self {
        self.load_balance = on;
        self
    }

    /// Command-line options for the server, as libpq's `options`: for
    /// example `-c search_path=app`.
    pub fn options(&mut self, options: &str) -> &mut Self {
        self.options = Some(options.into());
        self
    }

    /// The hosts, in the order given.
    pub fn hosts(&self) -> &[Host] {
        &self.hosts
    }

    /// Adds a host to try after the others.
    pub fn add_host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts.push(host_of(host, port));
        self
    }

    /// Replaces the hosts with one.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.hosts = vec![host_of(host, port)];
        self
    }
    /// The user name.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = user.into();
        self
    }
    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = Some(password.into());
        self
    }
    /// The database.
    pub fn dbname(&mut self, dbname: &str) -> &mut Self {
        self.dbname = Some(dbname.into());
        self
    }
    /// Opens a logical replication connection (`replication=database`):
    /// one that runs replication commands and streams a slot, with
    /// [`Conn::start_replication`](crate::Conn::start_replication). It runs
    /// only simple statements (`batch_execute`), not prepared ones.
    pub fn replication(&mut self, on: bool) -> &mut Self {
        self.replication = on;
        if on {
            self.physical_replication = false;
        }
        self
    }

    /// Opens a physical replication connection (`replication=true`): one
    /// that takes a base backup with
    /// [`Conn::base_backup`](crate::Conn::base_backup), as `pg_basebackup`
    /// does. It is connected to no database and runs replication commands
    /// only.
    pub fn physical_replication(&mut self, on: bool) -> &mut Self {
        self.physical_replication = on;
        if on {
            self.replication = false;
        }
        self
    }

    /// The Kerberos service name (libpq's `krbsrvname`, `postgres` by
    /// default) for a GSSAPI or SSPI login, which needs the `gssapi`
    /// feature: the ticket for `krbsrvname/host` comes from the credential
    /// cache (`kinit`), or on Windows from the logged-on user.
    pub fn krb_srv_name(&mut self, name: &str) -> &mut Self {
        self.krb_srv_name = name.into();
        self
    }

    /// A bearer token for an OAuth login (SASL OAUTHBEARER, RFC 7628), as
    /// PostgreSQL 18 takes with `hba` method `oauth`: one the application
    /// got from its identity provider. When the server offers OAUTHBEARER
    /// the token is sent; otherwise the login falls back to the password.
    /// A refused token ends the login with the server's error.
    pub fn oauth_token(&mut self, token: &str) -> &mut Self {
        self.oauth_token = Some(token.into());
        self
    }

    /// `application_name`, shown in `pg_stat_activity`.
    pub fn application_name(&mut self, name: &str) -> &mut Self {
        self.application_name = Some(name.into());
        self
    }
    /// The TLS mode.
    pub fn ssl_mode(&mut self, mode: SslMode) -> &mut Self {
        self.ssl_mode = mode;
        self
    }
    /// The newest protocol version to ask for, as a minor version of 3:
    /// 0 (the default, as libpq 18) or 2 (PostgreSQL 18's 3.2, with
    /// longer cancel keys). An older server answers with the version it
    /// has, which is then used.
    pub fn max_protocol_version(&mut self, minor: u16) -> &mut Self {
        self.max_protocol = minor.min(2);
        self
    }
    /// The oldest protocol version to accept (minor version of 3): a
    /// server that offers only an older one is refused.
    pub fn min_protocol_version(&mut self, minor: u16) -> &mut Self {
        self.min_protocol = minor.min(2);
        self
    }
    /// SCRAM channel binding (`channel_binding`, `PGCHANNELBINDING`).
    pub fn channel_binding(&mut self, cb: ChannelBinding) -> &mut Self {
        self.channel_binding = cb;
        self
    }
    /// A PEM file of root certificates to verify the server against, in
    /// place of the Mozilla roots.
    pub fn ssl_root_cert(&mut self, path: impl Into<std::path::PathBuf>) -> &mut Self {
        self.ssl_root_cert = Some(path.into());
        self
    }
    /// A client certificate chain and its key, both PEM.
    pub fn ssl_client_cert(
        &mut self,
        cert: impl Into<std::path::PathBuf>,
        key: impl Into<std::path::PathBuf>,
    ) -> &mut Self {
        self.ssl_cert = Some(cert.into());
        self.ssl_key = Some(key.into());
        self
    }
    /// How long each host's connect and login may take: 10 seconds unless
    /// set here or by `PGCONNECT_TIMEOUT`, so a host that never answers
    /// cannot hang the caller.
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
    /// How many server-side prepared statements the cache keeps. 0 keeps
    /// none, for a pooler in transaction mode: each statement is then parsed
    /// unnamed, though still in one round trip once its shape is known.
    pub fn statement_cache_capacity(&mut self, n: usize) -> &mut Self {
        self.statement_cache_capacity = n;
        self
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        match key {
            "host" => {
                let port = self.hosts.first().map_or(5432, port_of);
                self.hosts = value.split(',').map(|h| host_of(h, port)).collect();
            }
            "port" => {
                let ports: Vec<u16> = value
                    .split(',')
                    .map(|p| p.parse().map_err(|_| Error::Config("port is not a number")))
                    .collect::<Result<_>>()?;
                if ports.len() != 1 && ports.len() != self.hosts.len() {
                    return Err(Error::Config("the number of ports does not match the hosts"));
                }
                for (i, h) in self.hosts.iter_mut().enumerate() {
                    if let Some(&p) = ports.get(if ports.len() == 1 { 0 } else { i }) {
                        set_port(h, p);
                    }
                }
            }
            "user" => self.user = value.into(),
            "password" => self.password = Some(value.into()),
            "dbname" => self.dbname = Some(value.into()),
            "application_name" => self.application_name = Some(value.into()),
            "fallback_application_name" => {
                if self.application_name.is_none() {
                    self.application_name = Some(value.into())
                }
            }
            "options" => self.options = Some(value.into()),
            "krbsrvname" => self.krb_srv_name = value.into(),
            "max_protocol_version" => self.max_protocol = protocol_minor(value)?,
            "min_protocol_version" => self.min_protocol = protocol_minor(value)?,
            // The library is the platform's: GSSAPI on Unix, SSPI on
            // Windows.
            "gsslib" => {
                if !matches!(value, "" | "gssapi" | "sspi") {
                    return Err(Error::Config("gsslib is gssapi or sspi"));
                }
            }
            // GSS encryption of the connection is not done; TLS is.
            "gssencmode" => {
                if !matches!(value, "disable" | "prefer") {
                    return Err(Error::Config("gssencmode=require is not supported: use TLS"));
                }
            }
            "replication" => {
                (self.replication, self.physical_replication) = match value {
                    "database" => (true, false),
                    "true" | "on" | "yes" | "1" => (false, true),
                    "false" | "off" | "no" | "0" => (false, false),
                    _ => return Err(Error::Config("replication is database, true or false")),
                }
            }
            "sslmode" => {
                self.ssl_mode = match value {
                    "disable" | "allow" => SslMode::Disable,
                    "prefer" => SslMode::Prefer,
                    "require" => SslMode::Require,
                    "verify-ca" => SslMode::VerifyCa,
                    "verify-full" => SslMode::VerifyFull,
                    _ => return Err(Error::Config("unknown sslmode")),
                }
            }
            "channel_binding" => {
                self.channel_binding = match value {
                    "disable" => ChannelBinding::Disable,
                    "prefer" => ChannelBinding::Prefer,
                    "require" => ChannelBinding::Require,
                    _ => return Err(Error::Config("unknown channel_binding")),
                }
            }
            "sslrootcert" => self.ssl_root_cert = Some(value.into()),
            "sslcert" => self.ssl_cert = Some(value.into()),
            "sslkey" => self.ssl_key = Some(value.into()),
            "connect_timeout" => {
                let s: u64 = value.parse().map_err(|_| Error::Config("connect_timeout is not a number"))?;
                self.connect_timeout = (s > 0).then(|| Duration::from_secs(s));
            }
            "statement_cache_capacity" => {
                self.statement_cache_capacity =
                    value.parse().map_err(|_| Error::Config("statement_cache_capacity is not a number"))?
            }
            "target_session_attrs" => {
                self.target = parse_target(value).ok_or(Error::Config(
                    "target_session_attrs is not any, read-write, read-only, primary, standby or prefer-standby",
                ))?
            }
            "load_balance_hosts" => {
                self.load_balance = match value {
                    "disable" => false,
                    "random" => true,
                    _ => return Err(Error::Config("load_balance_hosts is not disable or random")),
                }
            }
            // Accepted so that strings written for libpq parse, and ignored.
            "client_encoding" | "keepalives" | "keepalives_idle" | "sslcompression" => {}
            _ => return Err(Error::Config("unknown connection setting")),
        }
        Ok(())
    }

    fn parse_url(s: &str) -> Result<Self> {
        let rest = s
            .strip_prefix("postgres://")
            .or_else(|| s.strip_prefix("postgresql://"))
            .ok_or_else(|| Error::Config("not a postgres:// URL"))?;
        let mut cfg = Config::new();
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        fn dec(v: &str) -> Result<std::borrow::Cow<'_, str>> {
            percent_decode(v, false).map_err(|_| Error::Config("bad percent-encoding"))
        }
        let hosts = match authority.rsplit_once('@') {
            Some((userinfo, hosts)) => {
                let (user, pass) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                if !user.is_empty() {
                    cfg.user = dec(user)?.into_owned();
                }
                if userinfo.contains(':') {
                    cfg.password = Some(dec(pass)?.into_owned());
                }
                hosts
            }
            None => authority,
        };
        if !hosts.is_empty() {
            cfg.hosts = hosts
                .split(',')
                .map(|hp| {
                    let (h, p) = split_host_port(hp)?;
                    let h = dec(h)?;
                    Ok(host_of(if h.is_empty() { "localhost" } else { &h }, p.unwrap_or(5432)))
                })
                .collect::<Result<_>>()?;
        }
        if !path.is_empty() {
            cfg.dbname = Some(dec(path)?.into_owned());
        }
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            cfg.set(&k, &v)?;
        }
        Ok(cfg)
    }

    fn parse_kv(s: &str) -> Result<Self> {
        let mut cfg = Config::new();
        let mut chars = s.chars().peekable();
        loop {
            while chars.next_if(|c| c.is_whitespace()).is_some() {}
            if chars.peek().is_none() {
                break;
            }
            let mut key = String::new();
            while let Some(c) = chars.next_if(|&c| c != '=' && !c.is_whitespace()) {
                key.push(c);
            }
            while chars.next_if(|c| c.is_whitespace()).is_some() {}
            if chars.next() != Some('=') {
                return Err(Error::Config("expected key=value"));
            }
            while chars.next_if(|c| c.is_whitespace()).is_some() {}
            let mut value = String::new();
            if chars.next_if_eq(&'\'').is_some() {
                loop {
                    match chars.next() {
                        Some('\\') => value.push(chars.next().ok_or_else(|| Error::Config("unterminated quote"))?),
                        Some('\'') => break,
                        Some(c) => value.push(c),
                        None => return Err(Error::Config("unterminated quote")),
                    }
                }
            } else {
                while let Some(c) = chars.next_if(|c| !c.is_whitespace()) {
                    if c == '\\' {
                        value.push(chars.next().ok_or_else(|| Error::Config("dangling backslash"))?);
                    } else {
                        value.push(c);
                    }
                }
            }
            cfg.set(&key, &value)?;
        }
        Ok(cfg)
    }
}

impl std::str::FromStr for Config {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        if s.starts_with("postgres://") || s.starts_with("postgresql://") {
            Self::parse_url(s)
        } else {
            Self::parse_kv(s)
        }
    }
}

fn host_of(h: &str, port: u16) -> Host {
    if h.starts_with('/') {
        Host::Unix(h.into(), port)
    } else {
        Host::Tcp(h.trim_start_matches('[').trim_end_matches(']').into(), port)
    }
}

fn port_of(h: &Host) -> u16 {
    match h {
        Host::Tcp(_, p) | Host::Unix(_, p) => *p,
    }
}

fn set_port(h: &mut Host, port: u16) {
    match h {
        Host::Tcp(_, p) | Host::Unix(_, p) => *p = port,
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

fn parse_target(v: &str) -> Option<TargetSessionAttrs> {
    Some(match v {
        "any" => TargetSessionAttrs::Any,
        "read-write" => TargetSessionAttrs::ReadWrite,
        "read-only" => TargetSessionAttrs::ReadOnly,
        "primary" => TargetSessionAttrs::Primary,
        "standby" => TargetSessionAttrs::Standby,
        "prefer-standby" => TargetSessionAttrs::PreferStandby,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_attrs_and_load_balancing() {
        let c: Config =
            "postgres://u@a,b:5433/d?target_session_attrs=read-write&load_balance_hosts=random".parse().unwrap();
        assert_eq!(c.target, TargetSessionAttrs::ReadWrite);
        assert!(c.load_balance);
        assert_eq!(c.hosts.len(), 2);
        let c: Config = "host=a target_session_attrs=prefer-standby".parse().unwrap();
        assert_eq!(c.target, TargetSessionAttrs::PreferStandby);
        assert!("host=a target_session_attrs=writer".parse::<Config>().is_err());
        assert!("host=a load_balance_hosts=yes".parse::<Config>().is_err());
    }

    #[test]
    fn url() {
        let c: Config =
            "postgres://al%40ice:p%3Ass@db1:5433,[::1]/app?sslmode=disable&application_name=a+b".parse().unwrap();
        assert_eq!(c.user, "al@ice");
        assert_eq!(c.password.as_deref(), Some("p:ss"));
        assert_eq!(c.hosts, vec![Host::Tcp("db1".into(), 5433), Host::Tcp("::1".into(), 5432)]);
        assert_eq!(c.dbname.as_deref(), Some("app"));
        assert_eq!(c.ssl_mode, SslMode::Disable);
        assert_eq!(c.application_name.as_deref(), Some("a b"));
        assert!(!format!("{c:?}").contains("p:ss"));
    }

    #[test]
    fn key_value() {
        let c: Config = "host=/tmp port=5444 user=u password='it\\'s secret' dbname = d".parse().unwrap();
        assert_eq!(c.hosts, vec![Host::Unix("/tmp".into(), 5444)]);
        assert_eq!(c.password.as_deref(), Some("it's secret"));
        assert_eq!(c.dbname.as_deref(), Some("d"));
    }

    #[test]
    fn refusals_never_quote_the_string() {
        let e = "postgres://u:hunter2@h/d?bogus=1".parse::<Config>().unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!("postgres://u:p@h:notaport/d".parse::<Config>().is_err());
        assert!("postgres://u:%zz@h/d".parse::<Config>().is_err());
    }
}
