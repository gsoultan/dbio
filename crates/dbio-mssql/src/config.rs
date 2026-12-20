//! Connection settings and their parsing.

use crate::error::{Error, Result};
use dbio_core::url::percent_decode;
use std::path::PathBuf;
use std::time::Duration;

/// How much of a connection TLS covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Encrypt {
    /// The login alone, so the password never crosses the network in the
    /// clear; the rest of the session is plain. What go-mssqldb's and
    /// ADO.NET's `encrypt=false` means. Every statement and result after
    /// the login can be read on the way: across a network not wholly
    /// trusted, use [`Encrypt::On`] with the certificate verified.
    #[default]
    Login,
    /// The whole session.
    On,
    /// No TLS at all. A server that requires encryption refuses it; one
    /// that does not receives the login, password included, in the clear.
    Off,
}

/// Everything a connection needs. Build one with [`Config::new`] and the
/// setters, or parse a URL (`sqlserver://user:pass@host:1433?database=app`)
/// or an ADO.NET string (`server=host,1433;user id=...;password=...`) with
/// `str::parse`.
///
/// `Debug` never prints the password.
#[derive(Clone)]
pub struct Config {
    pub(crate) host: String,
    pub(crate) port: u16,
    /// A named instance, whose port the browser service is asked for when
    /// no port was given.
    pub(crate) instance: Option<String>,
    pub(crate) port_given: bool,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) database: String,
    pub(crate) app_name: String,
    pub(crate) encrypt: Encrypt,
    pub(crate) trust_server_certificate: bool,
    pub(crate) root_cert: Option<PathBuf>,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) io_timeout: Option<Duration>,
    pub(crate) packet_size: u16,
    pub(crate) statement_cache_capacity: usize,
    pub(crate) max_value_size: usize,
    pub(crate) integrated: bool,
    pub(crate) spn: String,
    /// Always Encrypted, and the key store providers that open its keys.
    pub(crate) column_encryption: bool,
    /// MARS: sessions beside the first on the same connection.
    pub(crate) mars: bool,
    /// An Entra ID access token, in place of a user and password.
    pub(crate) access_token: Option<String>,
    #[cfg(feature = "always-encrypted")]
    pub(crate) key_stores: Vec<(String, std::sync::Arc<dyn crate::ae::KeyStoreProvider>)>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("database", &self.database)
            .field("encrypt", &self.encrypt)
            .field("trust_server_certificate", &self.trust_server_certificate)
            .field("connect_timeout", &self.connect_timeout)
            .field("statement_cache_capacity", &self.statement_cache_capacity)
            .field("column_encryption", &self.column_encryption)
            .field("mars", &self.mars)
            .field("access_token", &self.access_token.as_ref().map(|_| "<hidden>"))
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// The statement cache's default size.
pub const DEFAULT_STATEMENT_CACHE: usize = 256;

impl Config {
    /// Defaults: `localhost:1433`, the user `sa`, no password, the login's
    /// default database, the login encrypted.
    pub fn new() -> Self {
        Self {
            host: "localhost".into(),
            port: 1433,
            instance: None,
            port_given: false,
            user: "sa".into(),
            password: String::new(),
            database: String::new(),
            app_name: "dbio".into(),
            encrypt: Encrypt::Login,
            trust_server_certificate: false,
            root_cert: None,
            // A host that never answers cannot hang the caller.
            connect_timeout: Some(Duration::from_secs(15)),
            io_timeout: None,
            packet_size: 32767,
            statement_cache_capacity: DEFAULT_STATEMENT_CACHE,
            max_value_size: 256 << 20,
            integrated: false,
            spn: String::new(),
            column_encryption: false,
            mars: false,
            access_token: None,
            #[cfg(feature = "always-encrypted")]
            key_stores: Vec::new(),
        }
    }

    /// MARS (`MultipleActiveResultSets=true`): the connection is
    /// multiplexed, so that [`Conn::mars_session`](crate::Conn::mars_session)
    /// can open more sessions on it, each a connection of its own to use
    /// while another reads its rows. Off by default, as in ADO.NET.
    pub fn mars(&mut self, on: bool) -> &mut Self {
        self.mars = on;
        self
    }

    /// Logs in with a Microsoft Entra ID (Azure AD) access token for
    /// `https://database.windows.net/`, as ADO.NET's
    /// `SqlConnection.AccessToken`, in place of a user and password: from
    /// a managed identity, a service principal or `az account
    /// get-access-token --resource https://database.windows.net/`. The
    /// server must take federated authentication (Azure SQL, or SQL Server
    /// 2022 with Entra ID); the login goes over TLS.
    pub fn access_token(&mut self, token: &str) -> &mut Self {
        self.access_token = Some(token.to_owned());
        self
    }

    /// Always Encrypted (`Column Encryption Setting=Enabled`): values of
    /// encrypted columns are decrypted as they are read, and parameters
    /// sent to them encrypted, with keys the key store providers open.
    /// Needs the `always-encrypted` feature.
    pub fn column_encryption(&mut self, on: bool) -> &mut Self {
        self.column_encryption = on;
        self
    }

    /// Registers the provider that opens column master keys of the key
    /// store `name` (the `KEY_STORE_PROVIDER_NAME` of `CREATE COLUMN MASTER
    /// KEY`), and turns Always Encrypted on.
    #[cfg(feature = "always-encrypted")]
    pub fn key_store_provider(
        &mut self,
        name: &str,
        provider: std::sync::Arc<dyn crate::ae::KeyStoreProvider>,
    ) -> &mut Self {
        self.key_stores.retain(|(n, _)| !n.eq_ignore_ascii_case(name));
        self.key_stores.push((name.into(), provider));
        self.column_encryption = true;
        self
    }

    /// The host and port connected to.
    pub fn address(&self) -> (&str, u16) {
        (&self.host, self.port)
    }
    /// The server's host and port.
    pub fn host(&mut self, host: &str, port: u16) -> &mut Self {
        self.host = host.trim_start_matches('[').trim_end_matches(']').into();
        self.port = port;
        self.port_given = true;
        self
    }
    /// A named instance on the host. Without a port of its own, the SQL
    /// Server Browser service on the host (UDP 1434) is asked for it when
    /// connecting, within the connect timeout.
    pub fn named_instance(&mut self, name: &str) -> &mut Self {
        self.instance = (!name.is_empty()).then(|| name.into());
        self.port_given = false;
        self
    }
    /// The login name.
    pub fn user(&mut self, user: &str) -> &mut Self {
        self.user = user.into();
        self
    }
    /// Windows (integrated) authentication with Kerberos: the login is
    /// the ticket in the credential cache (`kinit`; on Windows, the
    /// logged-on user), not a user and password. Needs the `gssapi`
    /// feature. The server's principal is [`Config::server_spn`].
    pub fn integrated_security(&mut self, on: bool) -> &mut Self {
        self.integrated = on;
        self
    }
    /// The server's principal for integrated security; empty, the
    /// default, is `MSSQLSvc/host:port`.
    pub fn server_spn(&mut self, spn: &str) -> &mut Self {
        self.spn = spn.into();
        self
    }
    /// The principal integrated security asks a ticket for.
    #[cfg_attr(not(feature = "gssapi"), allow(dead_code))]
    pub(crate) fn service_principal(&self) -> String {
        if !self.spn.is_empty() {
            return self.spn.clone();
        }
        format!("MSSQLSvc/{}:{}", self.host, self.port)
    }
    /// The password.
    pub fn password(&mut self, password: &str) -> &mut Self {
        self.password = password.into();
        self
    }
    /// The database the session starts in; the login's default if empty.
    pub fn database(&mut self, database: &str) -> &mut Self {
        self.database = database.into();
        self
    }
    /// The application name the server records for the session.
    pub fn app_name(&mut self, name: &str) -> &mut Self {
        self.app_name = name.into();
        self
    }
    /// How much of the connection TLS covers.
    pub fn encrypt(&mut self, e: Encrypt) -> &mut Self {
        self.encrypt = e;
        self
    }
    /// Skips verifying the server's certificate, as a self-signed one
    /// needs. The connection is still encrypted, but to whoever answers.
    pub fn trust_server_certificate(&mut self, yes: bool) -> &mut Self {
        self.trust_server_certificate = yes;
        self
    }
    /// A PEM file of root certificates to verify the server against, in
    /// place of the Mozilla roots.
    pub fn root_cert(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.root_cert = Some(path.into());
        self
    }
    /// How long the connect and login may take: 15 seconds unless set, so
    /// a host that never answers cannot hang the caller.
    pub fn connect_timeout(&mut self, d: Duration) -> &mut Self {
        self.connect_timeout = Some(d);
        self
    }
    /// How long one read or write on the socket may block; `None` waits
    /// for ever. A statement whose reply does not come in time is
    /// cancelled with an ATTENTION and fails with [`Error::Timeout`]; the
    /// connection stays usable, and a transaction open at the time is
    /// rolled back. The wait for the server to acknowledge the cancel has
    /// the same bound; any other timeout closes the connection.
    ///
    /// [`Error::Timeout`]: crate::Error::Timeout
    pub fn io_timeout(&mut self, d: Option<Duration>) -> &mut Self {
        self.io_timeout = d;
        self
    }
    /// The TDS packet size asked for, 512 to 32767; 32767 by default,
    /// which saves a packet header and a read for every 4 KiB of a large
    /// result. The server may grant less.
    pub fn packet_size(&mut self, n: u16) -> &mut Self {
        self.packet_size = n.clamp(512, 32767);
        self
    }
    /// How many prepared statements the connection keeps on the server; 0
    /// keeps none, and a statement with parameters then runs with
    /// `sp_executesql` every time.
    pub fn statement_cache_capacity(&mut self, n: usize) -> &mut Self {
        self.statement_cache_capacity = n;
        self
    }
    /// The largest value read from the server, a `varchar(max)` or
    /// `varbinary(max)` above all: 256 MiB unless set. It bounds the memory
    /// a hostile server can make the driver take.
    pub fn max_value_size(&mut self, n: usize) -> &mut Self {
        self.max_value_size = n.min(i32::MAX as usize);
        self
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let flag = |v: &str| match v.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "false" | "0" | "no" => Ok(false),
            _ => Err(Error::Config("expected true or false")),
        };
        let secs = |v: &str| -> Result<Option<Duration>> {
            let d = v.parse::<u64>().map_err(|_| Error::Config("a timeout is not a number of seconds"))?;
            Ok((d != 0).then(|| Duration::from_secs(d)))
        };
        let number = |v: &str| v.parse::<usize>().map_err(|_| Error::Config("a setting is not a number"));
        match key.to_ascii_lowercase().as_str() {
            "server" | "data source" | "address" | "addr" => self.server(value)?,
            "port" => self.port = value.parse().map_err(|_| Error::Config("port is not a number"))?,
            "user id" | "uid" | "user" => self.user = value.into(),
            "password" | "pwd" => self.password = value.into(),
            "database" | "initial catalog" => self.database = value.into(),
            "app name" | "application name" => self.app_name = value.into(),
            "encrypt" => {
                self.encrypt = match value.to_ascii_lowercase().as_str() {
                    "disable" => Encrypt::Off,
                    "false" | "no" | "optional" => Encrypt::Login,
                    "true" | "yes" | "mandatory" | "strict" => Encrypt::On,
                    _ => return Err(Error::Config("unknown encrypt setting")),
                }
            }
            "trustservercertificate" | "trust server certificate" => self.trust_server_certificate = flag(value)?,
            "multipleactiveresultsets" | "multiple active result sets" | "mars" => self.mars = flag(value)?,
            "integrated security" | "trusted_connection" | "trusted connection" | "integratedsecurity" => {
                self.integrated = value.eq_ignore_ascii_case("sspi") || flag(value)?;
            }
            "serverspn" | "server spn" => self.spn = value.into(),
            "column encryption setting" | "columnencryption" | "column_encryption" => {
                self.column_encryption = value.eq_ignore_ascii_case("enabled") || flag(value)?;
            }
            // go-mssqldb's choice of Kerberos library: this driver has one.
            "authenticator" if value.eq_ignore_ascii_case("krb5") || value.eq_ignore_ascii_case("winsspi") => {
                self.integrated = true;
            }
            "certificate" | "rootcert" => self.root_cert = Some(value.into()),
            "connection timeout" | "connect timeout" | "dial timeout" => self.connect_timeout = secs(value)?,
            "io timeout" | "io_timeout" => self.io_timeout = secs(value)?,
            "packet size" => {
                let n = number(value)?;
                self.packet_size = n.clamp(512, 32767) as u16;
            }
            "statementcachecapacity" | "statement cache capacity" => self.statement_cache_capacity = number(value)?,
            "maxvaluesize" | "max value size" => self.max_value_size = number(value)?.min(i32::MAX as usize),
            // go-mssqldb's logging and keepalive, and a name the server only
            // records: nothing the driver does differently.
            "log" | "keepalive" | "workstation id" => {}
            _ => return Err(Error::Config("unknown connection setting")),
        }
        Ok(())
    }

    /// `host`, `host,port` or `host:port`; a named instance, `host\name`,
    /// whose port the SQL Server Browser service is asked for unless one is
    /// given too.
    fn server(&mut self, value: &str) -> Result<()> {
        let value = value.strip_prefix("tcp:").unwrap_or(value);
        let value = match value.split_once('\\') {
            Some((host, rest)) => {
                let (name, port) = rest.split_once(',').map_or((rest, None), |(n, p)| (n, Some(p)));
                self.named_instance(name.trim());
                match port {
                    Some(p) => {
                        self.port = p.trim().parse().map_err(|_| Error::Config("port is not a number"))?;
                        self.port_given = true;
                    }
                    None => self.port_given = false,
                }
                self.host = host.trim().into();
                return Ok(());
            }
            None => value,
        };
        let (host, port) = match value.split_once(',') {
            Some((h, p)) => (h, Some(p.trim())),
            None if value.matches(':').count() == 1 => match value.split_once(':') {
                Some((h, p)) => (h, Some(p)),
                None => (value, None),
            },
            None => (value, None),
        };
        self.host = host.trim().trim_start_matches('[').trim_end_matches(']').into();
        if let Some(p) = port {
            self.port = p.parse().map_err(|_| Error::Config("port is not a number"))?;
            self.port_given = true;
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
        let mut given = false;
        if !host.is_empty() {
            let (h, p) = split_host_port(host)?;
            cfg.host(&dec(h)?, p.unwrap_or(1433));
            given = p.is_some();
        }
        let path = path.trim_matches('/');
        if !path.is_empty() {
            cfg.named_instance(&dec(path)?);
        }
        cfg.port_given = given;
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            let v = percent_decode(v, true).map_err(|_| Error::Config("bad percent-encoding"))?;
            cfg.set(&k, &v)?;
        }
        Ok(cfg)
    }

    fn parse_ado(s: &str) -> Result<Self> {
        let mut cfg = Config::new();
        for part in s.split(';') {
            let Some((k, v)) = part.split_once('=') else {
                if part.trim().is_empty() {
                    continue;
                }
                return Err(Error::Config("a connection string setting has no ="));
            };
            cfg.set(k.trim(), v.trim())?;
        }
        Ok(cfg)
    }
}

fn dec(v: &str) -> Result<std::borrow::Cow<'_, str>> {
    percent_decode(v, false).map_err(|_| Error::Config("bad percent-encoding"))
}

impl std::str::FromStr for Config {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.strip_prefix("sqlserver://").or_else(|| s.strip_prefix("mssql://")) {
            Some(rest) => Self::parse_url(rest),
            None => Self::parse_ado(s),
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
        let c: Config = "sqlserver://s%40a:p%3Ass@db1:1444?database=shop&encrypt=true&TrustServerCertificate=true&statementCacheCapacity=8"
            .parse()
            .unwrap();
        assert_eq!(c.user, "s@a");
        assert_eq!(c.password, "p:ss");
        assert_eq!((c.host.as_str(), c.port), ("db1", 1444));
        assert_eq!(c.database, "shop");
        assert_eq!(c.encrypt, Encrypt::On);
        assert!(c.trust_server_certificate);
        assert_eq!(c.statement_cache_capacity, 8);
        assert!(!format!("{c:?}").contains("p:ss"));
    }

    #[test]
    fn ado() {
        let c: Config =
            "Server=tcp:db2,1500;User ID=app;Password=a;b=c;Initial Catalog=shop;Encrypt=disable;Connection Timeout=5"
                .parse()
                .unwrap_or_else(|_| Config::new());
        // A password with ; needs quoting ADO.NET-style, which is not
        // supported: the string above has an unknown setting `b`.
        assert_eq!(c.host, "localhost");
        let c: Config =
            "Server=tcp:db2,1500;User ID=app;Password=pw;Initial Catalog=shop;Encrypt=disable;Connection Timeout=5"
                .parse()
                .unwrap();
        assert_eq!((c.host.as_str(), c.port), ("db2", 1500));
        assert_eq!(c.user, "app");
        assert_eq!(c.database, "shop");
        assert_eq!(c.encrypt, Encrypt::Off);
        assert_eq!(c.connect_timeout, Some(Duration::from_secs(5)));
        let c: Config = "server=h:1600".parse().unwrap();
        assert_eq!((c.host.as_str(), c.port), ("h", 1600));
    }

    #[test]
    fn refusals_never_quote_the_string() {
        let e = "sqlserver://u:hunter2@h?bogus=1".parse::<Config>().unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!("sqlserver://u:p@h:notaport".parse::<Config>().is_err());
    }

    #[test]
    fn named_instances() {
        let c: Config = "sqlserver://u:p@h/SQLEXPRESS".parse().unwrap();
        assert_eq!((c.host.as_str(), c.instance.as_deref(), c.port_given), ("h", Some("SQLEXPRESS"), false));
        let c: Config = "sqlserver://u:p@h:1500/SQLEXPRESS".parse().unwrap();
        assert_eq!((c.port, c.instance.as_deref(), c.port_given), (1500, Some("SQLEXPRESS"), true));
        let c: Config = "server=h\\inst;user id=u".parse().unwrap();
        assert_eq!((c.host.as_str(), c.instance.as_deref(), c.port_given), ("h", Some("inst"), false));
        let c: Config = "server=h\\inst,1501".parse().unwrap();
        assert_eq!((c.port, c.instance.as_deref(), c.port_given), (1501, Some("inst"), true));
        let c: Config = "server=h,1502".parse().unwrap();
        assert_eq!((c.port, c.instance, c.port_given), (1502, None, true));
    }
}
