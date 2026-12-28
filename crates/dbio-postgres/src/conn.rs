//! The connection.

use crate::auth::{Binding, Scram, md5_password};
use crate::cache::{Cache, Statement, StmtInfo};
use crate::config::{ChannelBinding, Config, Host, SslMode, TargetSessionAttrs};
use crate::error::{DbError, Error, Result};
use crate::io::Io;
use crate::proto;
use crate::row::{Column, FromRow, Params, Row, Span, split_data_row};
use crate::tx::TxOptions;
use crate::types::{Format, FromSql, binary_result};
use dbio_core::buf::{BufMut, Reader};
use dbio_core::connect::Connect;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// A notification from `LISTEN`/`NOTIFY`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    /// The notifying backend's process ID.
    pub process_id: i32,
    /// The channel.
    pub channel: String,
    /// The payload.
    pub payload: String,
}

/// A handle that cancels the statement a connection is running, from any
/// thread, over a connection of its own.
#[derive(Clone, Debug)]
pub struct CancelToken {
    host: Host,
    process_id: i32,
    secret: Vec<u8>,
}

impl CancelToken {
    /// Sends the CancelRequest. Whether the statement is cancelled is up to
    /// the server; the statement then fails with SQLSTATE 57014.
    pub fn cancel(&self) -> Result<()> {
        dbio_core::transport::block_on(self.send::<crate::io::Stream>())
    }

    /// Sends the CancelRequest over `S`.
    pub(crate) async fn send<S: Connect>(&self) -> Result<()> {
        let mut stream: S = open(&self.host, Some(Duration::from_secs(10))).await?;
        stream.set_timeout(Some(Duration::from_secs(10)))?;
        let mut w = Vec::with_capacity(16 + self.secret.len());
        w.put_i32((12 + self.secret.len()) as i32);
        w.put_i32(80_877_102);
        w.put_i32(self.process_id);
        w.extend_from_slice(&self.secret);
        dbio_core::transport::write_all(&mut stream, &w).await?;
        // The server closes the connection once it has the request.
        let _ = dbio_core::transport::read(&mut stream, &mut [0u8; 1]).await;
        Ok(())
    }
}

pub(crate) type NoticeHandler = Box<dyn FnMut(&DbError) + Send>;

/// The protocol state of a connection over a transport `S`: everything a
/// connection does, written once as `async` code. The blocking
/// [`Conn`](crate::Conn) runs it over a blocking socket; the kinetio one
/// over kinetio's.
pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    pub(crate) cache: Cache,
    pub(crate) spans: Vec<Span>,
    pub(crate) formats: Vec<Format>,
    pub(crate) oids: Vec<crate::types::Oid>,
    pub(crate) copy_types: Vec<crate::types::Oid>,
    pub(crate) sql_scratch: String,
    pub(crate) batch_buf: Vec<u8>,
    pub(crate) batch_slots: Vec<u32>,
    /// Where each queued statement's messages end in `batch_buf`.
    pub(crate) batch_ends: Vec<usize>,
    /// How much of `batch_buf` a batch that is being read has sent.
    pub(crate) batch_sent: usize,
    /// How many of its statements are sent.
    pub(crate) batch_sent_n: usize,
    /// Whether each statement of the batch has its own Sync: a pipeline.
    pub(crate) batch_sync_each: bool,
    /// The last ReadyForQuery status: `I`dle, in a `T`ransaction, or in a
    /// failed transaction (`E`).
    pub(crate) status: u8,
    pub(crate) broken: bool,
    pub(crate) tx_depth: u32,
    /// A `BEGIN` not yet sent: it travels in front of the transaction's
    /// first statement.
    pub(crate) pending_begin: Option<TxOptions>,
    pub(crate) begin_failed: bool,
    /// ReadyForQuery messages still to come for results nobody will read:
    /// rows or batch results dropped unread, a rollback queued by a dropped
    /// transaction. They are skipped on the way to the next reply.
    pub(crate) owed: u32,
    host: Host,
    pub(crate) io_timeout: Option<Duration>,
    process_id: i32,
    secret: Vec<u8>,
    /// The protocol's minor version in use (3.0 or 3.2).
    pub(crate) protocol: u16,
    parameters: Vec<(Box<str>, Box<str>)>,
    notifications: VecDeque<Notification>,
    notice_handler: Option<NoticeHandler>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("host", &self.host)
            .field("process_id", &self.process_id)
            .field("status", &(self.status as char))
            .field("broken", &self.broken)
            .finish_non_exhaustive()
    }
}

async fn open<S: Connect>(host: &Host, timeout: Option<Duration>) -> Result<S> {
    match host {
        Host::Tcp(h, port) => Ok(S::connect_tcp(h, *port, timeout).await?),
        #[cfg(unix)]
        Host::Unix(dir, port) => Ok(S::connect_unix(&dir.join(format!(".s.PGSQL.{port}"))).await?),
        #[cfg(not(unix))]
        Host::Unix(..) => Err(Error::Config("Unix sockets are not supported on this platform")),
    }
}

/// Asks for TLS where the mode wants it. TLS is never used on a Unix
/// socket, as in libpq.
#[cfg_attr(not(feature = "tls"), allow(unused_mut, unused_variables))]
async fn negotiate_tls<S: Connect>(config: &Config, host: &Host, mut stream: S) -> Result<S> {
    let must = matches!(config.ssl_mode, SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull);
    if !stream.is_tcp() || config.ssl_mode == SslMode::Disable {
        return Ok(stream);
    }
    #[cfg(feature = "tls")]
    {
        let Host::Tcp(name, _) = host else { return Ok(stream) };
        dbio_core::transport::write_all(&mut stream, &[0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]).await?;
        // Exactly one byte: anything the server sent after it, before the
        // handshake, would otherwise be taken as if it came over TLS.
        let mut b = [0u8; 1];
        if dbio_core::transport::read(&mut stream, &mut b).await? == 0 {
            return Err(Error::Io(std::io::ErrorKind::UnexpectedEof.into()));
        }
        match b[0] {
            b'S' => crate::tls::connect(config, name, stream).await,
            b'N' if !must => Ok(stream),
            b'N' => Err(Error::Config("the server does not accept TLS, and sslmode requires it")),
            _ => Err(Error::Protocol("unexpected answer to SSLRequest")),
        }
    }
    #[cfg(not(feature = "tls"))]
    {
        let _ = host;
        if must {
            return Err(Error::Config("sslmode requires TLS, and this build has no TLS: enable the tls feature"));
        }
        Ok(stream)
    }
}

/// What [`Core::fits`] found of a server.
enum Fit {
    Yes,
    /// Not the kind preferred, but taken if no other is.
    Later,
    No(&'static str),
}

/// Shuffles the hosts' order, seeded by the clock: spreading connections
/// needs no more than that.
fn shuffle(v: &mut [usize]) {
    let mut x = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0x9e37_79b9_7f4a_7c15, |d| d.as_nanos() as u64)
        | 1;
    for i in (1..v.len()).rev() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.swap(i, (x % (i as u64 + 1)) as usize);
    }
}

impl<S: Connect> Core<S> {
    /// Connects with a [`Config`], trying its hosts in order (or shuffled,
    /// with `load_balance_hosts`) until one is the kind
    /// `target_session_attrs` asks for. A refusal that another host would
    /// give too, a wrong password or a missing database, stops there.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut order: Vec<usize> = (0..config.hosts.len()).collect();
        if config.load_balance {
            shuffle(&mut order);
        }
        let mut last = Error::Config("no hosts");
        // A primary, kept in case no standby answers: prefer-standby.
        let mut held: Option<Self> = None;
        for host in order.iter().filter_map(|&i| config.hosts.get(i)) {
            match Self::connect_host(config, host).await {
                Ok(mut c) => match c.fits(config.target).await {
                    Ok(Fit::Yes) => {
                        if let Some(mut h) = held.take() {
                            let _ = h.close().await;
                        }
                        return Ok(c);
                    }
                    Ok(Fit::Later) if held.is_none() => held = Some(c),
                    Ok(Fit::Later) => {
                        let _ = c.close().await;
                    }
                    Ok(Fit::No(why)) => {
                        let _ = c.close().await;
                        last = Error::Config(why);
                    }
                    Err(e) => {
                        let _ = c.close().await;
                        last = e;
                    }
                },
                Err(e) => {
                    let final_ = matches!(&e, Error::Auth(_) | Error::Kerberos(_) | Error::Config(_))
                        || e.code().is_some_and(|c| c.starts_with("28") || c == "3D000");
                    if final_ {
                        if let Some(mut h) = held.take() {
                            let _ = h.close().await;
                        }
                        return Err(e);
                    }
                    last = e;
                }
            }
        }
        match held {
            Some(h) => Ok(h),
            None => Err(last),
        }
    }

    /// Whether the server logged into is the kind asked for. PostgreSQL 14
    /// and later report `in_hot_standby` and `default_transaction_read_only`
    /// at login, so it costs no round trip; an older server is asked.
    async fn fits(&mut self, t: TargetSessionAttrs) -> Result<Fit> {
        use TargetSessionAttrs::*;
        if t == Any {
            return Ok(Fit::Yes);
        }
        let standby = match self.parameter("in_hot_standby") {
            Some(v) => v == "on",
            None => {
                self.query_opt::<(bool,), _>("SELECT pg_is_in_recovery()".statement(), &()).await?.is_some_and(|(b,)| b)
            }
        };
        Ok(match t {
            Any => Fit::Yes,
            Primary if standby => Fit::No("no server is a primary"),
            Standby if !standby => Fit::No("no server is a standby"),
            PreferStandby if !standby => Fit::Later,
            Primary | Standby | PreferStandby => Fit::Yes,
            ReadWrite => {
                if self.read_only(standby).await? {
                    Fit::No("no server takes writes")
                } else {
                    Fit::Yes
                }
            }
            ReadOnly => {
                if self.read_only(standby).await? {
                    Fit::Yes
                } else {
                    Fit::No("no server is read-only")
                }
            }
        })
    }

    /// Whether a session here is read-only by default.
    async fn read_only(&mut self, standby: bool) -> Result<bool> {
        if standby {
            return Ok(true);
        }
        Ok(match self.parameter("default_transaction_read_only") {
            Some(v) => v == "on",
            None => self
                .query_opt::<(String,), _>("SHOW transaction_read_only".statement(), &())
                .await?
                .is_some_and(|(v,)| v == "on"),
        })
    }

    async fn connect_host(config: &Config, host: &Host) -> Result<Self> {
        let deadline = config.connect_timeout.map(|t| Instant::now() + t);
        let mut stream: S = open(host, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        let stream = negotiate_tls(config, host, stream).await?;
        let mut conn = Core {
            io: Io::new(stream),
            cache: Cache::new(config.statement_cache_capacity),
            spans: Vec::with_capacity(16),
            formats: Vec::with_capacity(16),
            oids: Vec::with_capacity(16),
            copy_types: Vec::new(),
            sql_scratch: String::new(),
            batch_buf: Vec::new(),
            batch_slots: Vec::new(),
            batch_ends: Vec::new(),
            batch_sent: 0,
            batch_sent_n: 0,
            batch_sync_each: false,
            status: b'I',
            broken: false,
            tx_depth: 0,
            pending_begin: None,
            begin_failed: false,
            owed: 0,
            host: host.clone(),
            io_timeout: config.io_timeout,
            process_id: 0,
            secret: Vec::new(),
            protocol: 0,
            parameters: Vec::new(),
            notifications: VecDeque::new(),
            notice_handler: None,
        };
        conn.login(config, deadline).await?;
        conn.io.stream.set_timeout(config.io_timeout)?;
        conn.io.logged_in();
        Ok(conn)
    }
}

#[cfg(feature = "gssapi")]
fn gss_error(e: dbio_core::gss::Error) -> Error {
    Error::Kerberos(e.0.into())
}

impl<S: Connect> Core<S> {
    async fn login(&mut self, config: &Config, deadline: Option<Instant>) -> Result<()> {
        let mut params: Vec<(&str, &str)> = vec![
            ("user", &config.user),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO"),
            ("IntervalStyle", "postgres"),
        ];
        if let Some(d) = &config.dbname {
            params.push(("database", d));
        }
        if let Some(a) = &config.application_name {
            params.push(("application_name", a));
        }
        if let Some(o) = &config.options {
            params.push(("options", o));
        }
        if config.replication {
            params.push(("replication", "database"));
        } else if config.physical_replication {
            params.push(("replication", "true"));
        }
        let ask = config.max_protocol.max(config.min_protocol);
        self.protocol = ask;
        proto::startup(&mut self.io.wbuf, ask, &params);
        self.flush().await?;
        let password =
            || config.password.as_deref().ok_or_else(|| Error::Auth("the server asks for a password and none is set"));
        let mut scram: Option<Scram> = None;
        let mut sasl_done = false;
        let mut oauth = false;
        #[cfg(feature = "gssapi")]
        let mut gss: Option<dbio_core::gss::Client> = None;
        loop {
            if deadline.is_some_and(|d| Instant::now() > d) {
                return Err(Error::Io(std::io::ErrorKind::TimedOut.into()));
            }
            let (tag, s, e) = self.io.read_msg().await?;
            let body = self.io.body(s, e);
            match tag {
                b'R' => {
                    let mut r = Reader::new(body);
                    match r.i32().ok_or_else(|| Error::Protocol("short authentication request"))? {
                        0 => {}
                        3 => {
                            proto::password(&mut self.io.wbuf, password()?.as_bytes(), true);
                            self.flush().await?;
                        }
                        5 => {
                            let salt = r.array::<4>().ok_or_else(|| Error::Protocol("short MD5 salt"))?;
                            let p = md5_password(config.user.as_bytes(), password()?.as_bytes(), salt);
                            proto::password(&mut self.io.wbuf, p.as_bytes(), true);
                            self.flush().await?;
                        }
                        10 => {
                            let (mut offered, mut plus, mut bearer) = (false, false, false);
                            while let Some(m) = r.cstr() {
                                if m.is_empty() {
                                    break;
                                }
                                offered |= m == b"SCRAM-SHA-256";
                                plus |= m == b"SCRAM-SHA-256-PLUS";
                                bearer |= m == b"OAUTHBEARER";
                            }
                            if let (true, Some(token)) = (bearer, config.oauth_token.as_deref()) {
                                if config.channel_binding == ChannelBinding::Require {
                                    return Err(Error::Auth(
                                        "channel_binding=require, but the server asks for an OAuth login",
                                    ));
                                }
                                // A token is visible ASCII (RFC 6750's b64token).
                                if !token.bytes().all(|b| b.is_ascii_graphic()) || token.is_empty() {
                                    return Err(Error::Auth(
                                        "an oauth_token with characters a bearer token cannot have",
                                    ));
                                }
                                // RFC 7628: no channel binding, no authzid, then
                                // the token as a key-value pair.
                                oauth = true;
                                let mut first = Vec::with_capacity(token.len() + 24);
                                first.extend_from_slice(b"n,,\x01auth=Bearer ");
                                first.extend_from_slice(token.as_bytes());
                                first.extend_from_slice(b"\x01\x01");
                                proto::sasl_initial(&mut self.io.wbuf, "OAUTHBEARER", &first);
                                self.flush().await?;
                                continue;
                            }
                            if bearer && !offered && !plus {
                                return Err(Error::Auth(
                                    "the server asks for an OAuth login and no oauth_token is set",
                                ));
                            }
                            password()?;
                            let binding = self.binding(config.channel_binding, plus)?;
                            if !offered && !matches!(binding, Binding::EndPoint(_)) {
                                return Err(Error::Auth("the server offers no SASL mechanism this client knows"));
                            }
                            let mech = if matches!(binding, Binding::EndPoint(_)) {
                                "SCRAM-SHA-256-PLUS"
                            } else {
                                "SCRAM-SHA-256"
                            };
                            let (s, first) = Scram::start(binding)?;
                            scram = Some(s);
                            sasl_done = true;
                            proto::sasl_initial(&mut self.io.wbuf, mech, first.as_bytes());
                            self.flush().await?;
                        }
                        // The token was refused: the server sends its error
                        // status as JSON, the client ends the exchange with
                        // a lone separator, and an ErrorResponse follows.
                        11 if oauth => {
                            proto::password(&mut self.io.wbuf, b"\x01", false);
                            self.flush().await?;
                        }
                        // OAUTHBEARER has no server-final message.
                        12 if oauth => return Err(Error::Protocol("a SASL final message in an OAuth login")),
                        11 => {
                            let s = scram
                                .as_mut()
                                .ok_or_else(|| Error::Protocol("SASL continue without a SASL exchange"))?;
                            // As the server ran it through SASLprep when the password was set.
                            let prepared = dbio_core::saslprep::prepare(password()?);
                            let reply = s.finish(prepared.as_bytes(), r.rest())?;
                            proto::password(&mut self.io.wbuf, reply.as_bytes(), false);
                            self.flush().await?;
                        }
                        12 => {
                            scram
                                .take()
                                .ok_or_else(|| Error::Protocol("SASL final without a SASL exchange"))?
                                .verify(r.rest())?;
                        }
                        #[cfg(feature = "gssapi")]
                        code @ (7 | 9) => {
                            let host = match &self.host {
                                Host::Tcp(h, _) => h.as_str(),
                                Host::Unix(..) => "localhost",
                            };
                            let target = dbio_core::gss::principal(&config.krb_srv_name, host, None);
                            let opts = dbio_core::gss::Options { negotiate: code == 9, no_mutual: false };
                            let (c, token) = dbio_core::gss::Client::new(&target, None, opts).map_err(gss_error)?;
                            gss = Some(c);
                            proto::password(&mut self.io.wbuf, &token, false);
                            self.flush().await?;
                        }
                        #[cfg(feature = "gssapi")]
                        8 => {
                            let c =
                                gss.as_mut().ok_or_else(|| Error::Protocol("GSS continue without a GSS exchange"))?;
                            let token = c.step(r.rest()).map_err(gss_error)?;
                            if !token.is_empty() {
                                proto::password(&mut self.io.wbuf, &token, false);
                                self.flush().await?;
                            }
                        }
                        #[cfg(not(feature = "gssapi"))]
                        7..=9 => return Err(Error::Auth("Kerberos and SSPI need the gssapi feature")),
                        2 => return Err(Error::Auth("Kerberos V5 (not GSSAPI) is not supported")),
                        _ => return Err(Error::Auth("unknown authentication method")),
                    }
                }
                b'K' => {
                    let mut r = Reader::new(body);
                    self.process_id = r.i32().ok_or_else(|| Error::Protocol("short BackendKeyData"))?;
                    let key = r.rest();
                    // 4 bytes in protocol 3.0, up to 256 in 3.2.
                    if key.len() < 4 || key.len() > 256 {
                        return Err(Error::Protocol("a cancel key of a length the protocol does not allow"));
                    }
                    self.secret = key.to_vec();
                }
                b'S' => self.parameter_status(s, e),
                b'N' => self.notice(s, e),
                b'v' => {
                    // NegotiateProtocolVersion: the newest minor version the
                    // server has, and any options it declined.
                    let mut r = Reader::new(body);
                    let newest = r.i32().ok_or_else(|| Error::Protocol("short NegotiateProtocolVersion"))?;
                    let minor = u16::try_from(newest & 0xffff).unwrap_or(0);
                    if minor > self.protocol {
                        return Err(Error::Protocol("the server offered a newer protocol than was asked for"));
                    }
                    if minor < config.min_protocol {
                        return Err(Error::Config("the server's protocol is older than min_protocol_version"));
                    }
                    self.protocol = minor;
                }
                b'E' => return Err(Error::Db(Box::new(DbError::parse(body)))),
                b'Z' => {
                    if config.channel_binding == ChannelBinding::Require && !sasl_done {
                        // libpq's rule: without SCRAM there was nothing to bind.
                        return Err(Error::Auth("channel_binding=require, but the server did not use SCRAM"));
                    }
                    if scram.is_some() {
                        // A server that skips SASLFinal never proved it knew the password.
                        return Err(Error::Auth("SCRAM: the server never sent its signature"));
                    }
                    self.status = body.first().copied().unwrap_or(b'I');
                    return Ok(());
                }
                _ => return Err(Error::Protocol("unexpected message during login")),
            }
        }
    }

    /// How SCRAM binds to this connection's channel: to the server's
    /// certificate when there is TLS, the server offers PLUS and binding
    /// is not off.
    fn binding(&self, mode: ChannelBinding, plus: bool) -> Result<Binding> {
        if mode == ChannelBinding::Disable {
            return Ok(Binding::None);
        }
        #[cfg(feature = "tls")]
        if let Some(cert) = dbio_core::connect::Connect::peer_certificate(&self.io.stream) {
            if !plus {
                if mode == ChannelBinding::Require {
                    return Err(Error::Auth("channel_binding=require, but the server offers no SCRAM-SHA-256-PLUS"));
                }
                return Ok(Binding::Unoffered);
            }
            return match crate::auth::end_point_hash(cert) {
                Some(h) => Ok(Binding::EndPoint(h)),
                None if mode == ChannelBinding::Require => {
                    Err(Error::Auth("channel_binding=require, but the server certificate's hash is not one to bind to"))
                }
                None => Ok(Binding::None),
            };
        }
        let _ = plus;
        if mode == ChannelBinding::Require {
            return Err(Error::Auth("channel_binding=require needs TLS"));
        }
        Ok(Binding::None)
    }

    // ---- plumbing ----------------------------------------------------------

    #[inline]
    pub(crate) async fn flush(&mut self) -> Result<()> {
        let r = self.io.flush().await;
        if r.is_err() {
            self.broken = true;
        }
        r
    }

    /// The next message other than a notice, a notification or a parameter
    /// change, which are handled on the way, and other than the replies
    /// [`Core::owed`] counts.
    #[inline]
    pub(crate) async fn recv(&mut self) -> Result<(u8, usize, usize)> {
        loop {
            let (tag, s, e) = match self.io.read_msg().await {
                Ok(m) => m,
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            match tag {
                b'N' => self.notice(s, e),
                b'A' => self.notification(s, e),
                b'S' => self.parameter_status(s, e),
                _ if self.owed > 0 => {
                    if tag == b'Z' {
                        self.owed -= 1;
                        self.status = self.io.byte(s).unwrap_or(b'I');
                    }
                }
                _ => return Ok((tag, s, e)),
            }
        }
    }

    /// [`recv`](Self::recv) with a deadline: `None` once it passes with no
    /// whole message read. A message read in part stays buffered, so ending
    /// the wait loses nothing.
    pub(crate) async fn recv_by(&mut self, deadline: Option<Instant>) -> Result<Option<(u8, usize, usize)>> {
        let Some(deadline) = deadline else { return self.recv().await.map(Some) };
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() && !self.io.has_buffered() {
                return Ok(None);
            }
            self.io.stream.set_timeout(Some(left.max(Duration::from_millis(1))))?;
            let r = self.io.read_msg().await;
            self.io.stream.set_timeout(self.io_timeout)?;
            let (tag, s, e) = match r {
                Ok(m) => m,
                Err(Error::Io(e))
                    if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) =>
                {
                    self.io.interrupted = false;
                    return Ok(None);
                }
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            match tag {
                b'N' => self.notice(s, e),
                b'A' => self.notification(s, e),
                b'S' => self.parameter_status(s, e),
                _ if self.owed > 0 => {
                    if tag == b'Z' {
                        self.owed -= 1;
                        self.status = self.io.byte(s).unwrap_or(b'I');
                    }
                }
                _ => return Ok(Some((tag, s, e))),
            }
        }
    }

    #[inline]
    pub(crate) fn body(&self, s: usize, e: usize) -> &[u8] {
        self.io.body(s, e)
    }

    #[cold]
    pub(crate) fn notice(&mut self, s: usize, e: usize) {
        if let Some(h) = self.notice_handler.as_mut() {
            h(&DbError::parse(self.io.body(s, e)));
        }
    }

    #[cold]
    fn notification(&mut self, s: usize, e: usize) {
        let mut r = Reader::new(self.io.body(s, e));
        let (Some(pid), Some(ch), Some(p)) = (r.i32(), r.cstr(), r.cstr()) else { return };
        self.notifications.push_back(Notification {
            process_id: pid,
            channel: String::from_utf8_lossy(ch).into_owned(),
            payload: String::from_utf8_lossy(p).into_owned(),
        });
    }

    #[cold]
    pub(crate) fn parameter_status(&mut self, s: usize, e: usize) {
        let mut r = Reader::new(self.io.body(s, e));
        let (Some(k), Some(v)) = (r.cstr(), r.cstr()) else { return };
        let (k, v) = (String::from_utf8_lossy(k), String::from_utf8_lossy(v));
        match self.parameters.iter_mut().find(|(n, _)| **n == *k) {
            Some(p) => p.1 = v.into(),
            None => self.parameters.push((k.into(), v.into())),
        }
    }

    /// Reads up to ReadyForQuery after an ErrorResponse at `(s, e)`, and
    /// returns that error.
    pub(crate) async fn fail(&mut self, s: usize, e: usize) -> Error {
        let err = DbError::parse(self.body(s, e));
        if let Err(io) = self.drain().await {
            return io;
        }
        Error::Db(Box::new(err))
    }

    /// Reads up to and including ReadyForQuery.
    pub(crate) async fn drain(&mut self) -> Result<()> {
        loop {
            let (tag, s, _) = self.recv().await?;
            if tag == b'Z' {
                self.status = self.io.byte(s).unwrap_or(b'I');
                return Ok(());
            }
        }
    }

    /// Expects `want`, failing on an error or anything else.
    #[inline]
    pub(crate) async fn expect(&mut self, want: u8) -> Result<(usize, usize)> {
        let (tag, s, e) = self.recv().await?;
        if tag == want {
            return Ok((s, e));
        }
        Err(self.unexpected(tag, s, e).await)
    }

    pub(crate) async fn unexpected(&mut self, tag: u8, s: usize, e: usize) -> Error {
        if tag == b'E' {
            return self.fail(s, e).await;
        }
        self.broken = true;
        Error::Protocol("unexpected message")
    }

    #[inline]
    pub(crate) fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.broken = true;
        }
        if self.broken {
            return Err(Error::Closed);
        }
        if self.begin_failed {
            return Err(Error::TxNotBegun);
        }
        Ok(())
    }

    // ---- statements --------------------------------------------------------

    /// The cached statement for `sql`, described and prepared first if new.
    #[inline]
    pub(crate) async fn slot_for(&mut self, sql: &str) -> Result<u32> {
        match self.cache.lookup(sql) {
            Some(s) => Ok(s),
            None => self.describe(sql, false).await,
        }
    }

    pub(crate) async fn describe(&mut self, sql: &str, pin: bool) -> Result<u32> {
        self.check()?;
        let named = pin || self.cache.keeps_named();
        // A statement gone stale is closed on the server in passing too.
        let evicted = match self.cache.replaced.pop() {
            None if !pin => self.cache.evict().flatten(),
            r => r,
        };
        let name = self.cache.new_name(named);
        let w = &mut self.io.wbuf;
        if let Some(old) = &evicted {
            proto::close_statement(w, old);
        }
        proto::parse(w, &name, sql, &[]);
        proto::describe_statement(w, &name);
        w.extend_from_slice(proto::SYNC);
        self.flush().await?;
        if evicted.is_some() {
            self.expect(b'3').await?;
        }
        self.expect(b'1').await?;
        let (s, e) = self.expect(b't').await?;
        let params = {
            let mut r = Reader::new(self.body(s, e));
            let n = r.i16().ok_or_else(|| Error::Protocol("short ParameterDescription"))?;
            (0..n.max(0)).map(|_| r.u32()).collect::<Option<Box<[u32]>>>()
        };
        let params = params.ok_or_else(|| {
            self.broken = true;
            Error::Protocol("short ParameterDescription")
        })?;
        let (tag, s, e) = self.recv().await?;
        let columns = match tag {
            b'n' => Box::default(),
            b'T' => match parse_row_description(self.body(s, e), false) {
                Some(c) => c,
                None => {
                    self.broken = true;
                    return Err(Error::Protocol("malformed RowDescription"));
                }
            },
            _ => return Err(self.unexpected(tag, s, e).await),
        };
        let (s, _) = self.expect(b'Z').await?;
        self.status = self.io.byte(s).unwrap_or(b'I');
        let result_formats = StmtInfo::compact_formats(&columns);
        Ok(self.cache.insert(StmtInfo { name, sql: sql.into(), params, columns, result_formats }, pin))
    }

    /// Writes the transaction's deferred `BEGIN`, if one is waiting, into the
    /// same Sync as what follows, so that a refused `BEGIN` takes the
    /// statement down with it.
    #[inline]
    pub(crate) fn write_begin(&mut self) -> Option<TxOptions> {
        let opts = self.pending_begin.take()?;
        let w = &mut self.io.wbuf;
        w.put_u8(b'P');
        let at = w.reserve_len();
        w.put_u8(0);
        opts.write_begin(w);
        w.put_u8(0);
        w.put_i16(0);
        w.patch_len(at);
        w.extend_from_slice(proto::BIND_UNNAMED_EMPTY);
        w.extend_from_slice(proto::EXECUTE);
        Some(opts)
    }

    /// Reads the replies to a deferred `BEGIN`.
    pub(crate) async fn read_begin(&mut self) -> Result<()> {
        for want in *b"12C" {
            let (tag, s, e) = self.recv().await?;
            if tag != want {
                let err = self.unexpected(tag, s, e).await;
                if matches!(err, Error::Db(_)) {
                    self.begin_failed = true;
                }
                return Err(err);
            }
        }
        Ok(())
    }

    /// Writes Bind for the statement in `slot` with `params` into `w`.
    #[inline]
    pub(crate) fn write_bind<P: Params + ?Sized>(
        w: &mut Vec<u8>,
        formats: &mut Vec<Format>,
        info: &StmtInfo,
        params: &P,
    ) -> Result<()> {
        let n = info.params.len();
        if params.count() != n {
            return Err(Error::ParamCount { expected: n, got: params.count() });
        }
        if !info.named() {
            proto::parse(w, "", &info.sql, &info.params);
        }
        w.put_u8(b'B');
        let at = w.reserve_len();
        w.put_u8(0);
        w.put_cstr(info.name.as_bytes());
        w.put_i16(n as i16);
        let fmt_at = w.len();
        w.resize(fmt_at + 2 * n, 0);
        w.put_i16(n as i16);
        formats.clear();
        params.encode(&info.params, w, formats)?;
        // `fmt_at` was sized for one format per parameter above.
        if let Some(slots) = w.get_mut(fmt_at..fmt_at + 2 * n) {
            for (slot, f) in slots.chunks_exact_mut(2).zip(formats.iter()) {
                slot.copy_from_slice(&(*f as i16).to_be_bytes());
            }
        }
        w.put_i16(info.result_formats.len() as i16);
        for &f in info.result_formats.iter() {
            w.put_i16(f);
        }
        w.patch_len(at);
        if !info.named() {
            // Parsed again, it may return other columns than it did: a table
            // changed. Nothing but the server's own description says so.
            w.extend_from_slice(proto::DESCRIBE_PORTAL);
        }
        Ok(())
    }

    /// Takes over the description at `(s, e)` of the rows an unnamed
    /// statement is about to return, if it is not the one cached.
    #[inline]
    pub(crate) fn take_portal(&mut self, slot: u32, tag: u8, s: usize, e: usize) -> Result<()> {
        let body = self.io.body(s, e);
        let cached = &self.cache.info(slot)?.columns;
        if if tag == b'T' { same_columns(body, cached) } else { cached.is_empty() } {
            return Ok(());
        }
        let columns = if tag == b'T' { parse_row_description(body, true) } else { Some(Box::default()) };
        let Some(columns) = columns else {
            self.broken = true;
            return Err(Error::Protocol("malformed RowDescription"));
        };
        self.cache.set_columns(slot, columns);
        Ok(())
    }

    /// Sends the statement in `slot` and reads up to its BindComplete.
    #[inline]
    pub(crate) async fn start<P: Params + ?Sized>(&mut self, slot: u32, params: &P) -> Result<()> {
        self.check()?;
        let begin = self.write_begin();
        let info = self.cache.info(slot)?;
        let named = info.named();
        let mark = self.io.wbuf.len();
        if let Err(e) = Self::write_bind(&mut self.io.wbuf, &mut self.formats, info, params) {
            self.io.wbuf.truncate(mark);
            self.pending_begin = begin;
            return Err(e);
        }
        self.io.wbuf.extend_from_slice(proto::EXECUTE_SYNC);
        self.flush().await?;
        if begin.is_some() {
            self.read_begin().await?;
        }
        if !named {
            self.expect(b'1').await?;
        }
        self.expect(b'2').await?;
        if named {
            return Ok(());
        }
        match self.recv().await? {
            (tag @ (b'T' | b'n'), s, e) => self.take_portal(slot, tag, s, e),
            (tag, s, e) => Err(self.unexpected(tag, s, e).await),
        }
    }

    /// Runs a statement, trying again with a fresh description if the
    /// server says the cached statement went stale, as after `DISCARD ALL`
    /// or a change to a table a `SELECT *` reads, when doing so cannot run
    /// anything twice. The table may change again meanwhile, so a few times.
    #[inline]
    pub(crate) async fn run<P: Params + ?Sized>(&mut self, stmt: StatementRef<'_>, params: &P) -> Result<u32> {
        let sql = match stmt {
            StatementRef::Sql(sql) => sql,
            StatementRef::Prepared(st) => {
                let slot = self.cache.resolve(st).ok_or_else(|| Error::Config("the statement was deallocated"))?;
                return self.start(slot, params).await.map(|()| slot);
            }
        };
        let mut tries = 0;
        loop {
            let slot = self.slot_for(sql).await?;
            match self.start(slot, params).await {
                Ok(()) => return Ok(slot),
                Err(Error::Db(e)) if stale(&e) => {
                    self.cache.mark_stale(slot);
                    tries += 1;
                    if tries == STALE_TRIES || self.tx_depth > 0 || self.status != b'I' {
                        return Err(Error::Db(e));
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    // ---- what the public API runs -------------------------------------------

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, stmt: StatementRef<'_>, params: &P) -> Result<u64> {
        let slot = self.run(stmt, params).await?;
        RawRows::new(self, slot).finish().await
    }

    pub(crate) async fn query_opt<T: FromRow, P: Params + ?Sized>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
    ) -> Result<Option<T>> {
        let slot = self.run(stmt, params).await?;
        let mut rows = RawRows::new(self, slot);
        let first = match rows.next().await? {
            Some(row) => Some(T::from_row(&row)),
            None => return Ok(None),
        };
        let more = rows.next().await?.is_some();
        rows.finish().await?;
        if more {
            return Err(Error::TooManyRows);
        }
        first.transpose()
    }

    /// One row of one column, for the driver's own statements.
    pub(crate) async fn scalar<R: for<'a> FromSql<'a>, P: Params + ?Sized>(
        &mut self,
        sql: &str,
        params: &P,
    ) -> Result<R> {
        match self.query_opt::<(R,), P>(sql.statement(), params).await? {
            Some((v,)) => Ok(v),
            None => Err(Error::NoRows),
        }
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
        mut f: F,
    ) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let slot = self.run(stmt, params).await?;
        let mut rows = RawRows::new(self, slot);
        let mut n = 0;
        let mut user_err = None;
        while let Some(row) = rows.next().await? {
            if user_err.is_none() {
                match f(&row) {
                    Ok(()) => n += 1,
                    Err(e) => user_err = Some(e),
                }
            }
        }
        user_err.map_or(Ok(n), Err)
    }

    pub(crate) async fn query_all<T: FromRow, P: Params + ?Sized>(
        &mut self,
        stmt: StatementRef<'_>,
        params: &P,
    ) -> Result<Vec<T>> {
        let mut out = Vec::new();
        let slot = self.run(stmt, params).await?;
        let mut rows = RawRows::new(self, slot);
        let mut err = None;
        while let Some(row) = rows.next().await? {
            if err.is_none() {
                match T::from_row(&row) {
                    Ok(v) => out.push(v),
                    Err(e) => err = Some(e),
                }
            }
        }
        err.map_or(Ok(out), Err)
    }

    pub(crate) async fn batch_execute(&mut self, sql: &str) -> Result<()> {
        self.check()?;
        let begin = self.pending_begin.take();
        match &begin {
            Some(o) => proto::query_after_begin(&mut self.io.wbuf, o, &[sql]),
            None => proto::query(&mut self.io.wbuf, &[sql]),
        }
        self.flush().await?;
        let mut first_done = false;
        let mut err = None;
        loop {
            let (tag, s, e) = self.recv().await?;
            match tag {
                b'C' | b'I' => first_done = true,
                b'T' | b'D' => {}
                b'E' => {
                    if begin.is_some() && !first_done {
                        self.begin_failed = true;
                    }
                    err = Some(DbError::parse(self.body(s, e)));
                }
                b'G' => {
                    // A COPY FROM STDIN has no data here: refuse it.
                    let w = &mut self.io.wbuf;
                    w.put_u8(b'f');
                    let at = w.reserve_len();
                    w.put_cstr(b"COPY FROM STDIN is not supported by batch_execute; use copy_in");
                    w.patch_len(at);
                    self.flush().await?;
                }
                b'H' | b'd' | b'c' => {}
                b'Z' => {
                    self.status = self.body(s, e).first().copied().unwrap_or(b'I');
                    return match err {
                        Some(e) => Err(Error::Db(Box::new(e))),
                        None => Ok(()),
                    };
                }
                _ => return Err(self.unexpected(tag, s, e).await),
            }
        }
    }

    pub(crate) async fn prepare(&mut self, sql: &str) -> Result<Statement> {
        let slot = self.describe(sql, true).await?;
        Ok(self.cache.handle(slot))
    }

    pub(crate) fn describe_statement(&self, stmt: Statement) -> Option<(&[u32], &[Column])> {
        let info = self.cache.info(self.cache.resolve(stmt)?).ok()?;
        Some((&info.params, &info.columns))
    }

    pub(crate) async fn deallocate(&mut self, stmt: Statement) -> Result<()> {
        self.check()?;
        let Some(slot) = self.cache.resolve(stmt) else { return Ok(()) };
        if let Some(name) = self.cache.remove(slot) {
            proto::close_statement(&mut self.io.wbuf, &name);
            self.io.wbuf.extend_from_slice(proto::SYNC);
            self.flush().await?;
            self.expect(b'3').await?;
            self.expect(b'Z').await?;
        }
        Ok(())
    }

    pub(crate) async fn clear_statement_cache(&mut self) -> Result<()> {
        self.check()?;
        let names = self.cache.clear();
        if names.is_empty() {
            return Ok(());
        }
        for n in &names {
            proto::close_statement(&mut self.io.wbuf, n);
        }
        self.io.wbuf.extend_from_slice(proto::SYNC);
        self.flush().await?;
        for _ in &names {
            self.expect(b'3').await?;
        }
        self.expect(b'Z').await.map(drop)
    }

    pub(crate) fn notifications(&mut self) -> &mut VecDeque<Notification> {
        &mut self.notifications
    }

    pub(crate) async fn wait_for_notification(&mut self, timeout: Duration) -> Result<Option<Notification>> {
        self.check()?;
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(n) = self.notifications.pop_front() {
                return Ok(Some(n));
            }
            if self.owed > 0 {
                // Unread replies first: notifications may be behind them.
                self.settle().await?;
                continue;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(None);
            }
            // A partial message read before the timeout stays buffered, so
            // timing out here loses nothing.
            self.io.stream.set_timeout(Some(left.max(Duration::from_millis(1))))?;
            let r = self.io.read_msg().await;
            self.io.stream.set_timeout(self.io_timeout)?;
            let (tag, s, e) = match r {
                Ok(m) => m,
                Err(Error::Io(e))
                    if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) =>
                {
                    self.io.interrupted = false;
                    return Ok(None);
                }
                Err(e) => {
                    self.broken = true;
                    return Err(e);
                }
            };
            match tag {
                b'A' => self.notification(s, e),
                b'N' => self.notice(s, e),
                b'S' => self.parameter_status(s, e),
                b'E' => {
                    // A FATAL error while idle: the server is ending the session.
                    let err = DbError::parse(self.body(s, e));
                    self.broken = true;
                    return Err(Error::Db(Box::new(err)));
                }
                _ => {
                    self.broken = true;
                    return Err(Error::Protocol("unexpected message while idle"));
                }
            }
        }
    }

    /// Sends what dropped values queued and reads the replies they are
    /// owed, so the connection is idle with nothing in flight.
    pub(crate) async fn settle(&mut self) -> Result<()> {
        if self.broken {
            return Err(Error::Closed);
        }
        if !self.io.wbuf.is_empty() {
            self.flush().await?;
        }
        while self.owed > 0 {
            let (tag, s, e) = match self.io.read_msg().await {
                Ok(m) => m,
                Err(err) => {
                    self.broken = true;
                    return Err(err);
                }
            };
            match tag {
                b'N' => self.notice(s, e),
                b'A' => self.notification(s, e),
                b'S' => self.parameter_status(s, e),
                b'Z' => {
                    self.owed -= 1;
                    self.status = self.io.byte(s).unwrap_or(b'I');
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn set_notice_handler(&mut self, f: NoticeHandler) {
        self.notice_handler = Some(f);
    }

    pub(crate) fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters.iter().find(|(k, _)| &**k == name).map(|(_, v)| &**v)
    }

    pub(crate) fn process_id(&self) -> i32 {
        self.process_id
    }

    pub(crate) fn cancel_token(&self) -> CancelToken {
        CancelToken { host: self.host.clone(), process_id: self.process_id, secret: self.secret.clone() }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    pub(crate) fn transaction_status(&self) -> u8 {
        if self.begin_failed {
            b'E'
        } else if self.owed > 0 && self.tx_depth == 0 {
            // A rollback, or results nobody reads, are still in flight; once
            // they are through the session is idle.
            b'I'
        } else {
            self.status
        }
    }

    /// Whether the connection is idle: no transaction, nothing queued or
    /// unread. Anything else could leak into a pool's next borrower.
    pub(crate) fn is_idle(&self) -> bool {
        !self.is_closed()
            && self.tx_depth == 0
            && self.pending_begin.is_none()
            && self.status == b'I'
            && self.owed == 0
            && self.io.wbuf.is_empty()
    }
}

impl<S: Connect> Core<S> {
    pub(crate) fn check_conn(&mut self) -> bool {
        if self.is_closed() || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.broken = true;
        }
        !self.broken
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        if self.is_closed() {
            self.broken = true;
            return Ok(());
        }
        self.broken = true;
        self.io.wbuf.clear();
        self.io.wbuf.extend_from_slice(proto::TERMINATE);
        let r = self.io.flush().await;
        self.io.stream.shutdown();
        r
    }

    /// Sends what is queued if the socket takes it at once, as dropped
    /// values need: a rollback queued by a dropped transaction must reach
    /// the server now, not with the connection's next statement. A send
    /// that would wait leaves the connection closed.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn flush_now(&mut self) {
        if !self.io.wbuf.is_empty() && dbio_core::transport::poll_once(self.flush()).is_none() {
            self.broken = true;
        }
    }

    /// Ends the session without waiting: what `Drop` can do. Over a
    /// blocking socket this is [`Core::close`]; over a non-blocking one,
    /// Terminate goes out if the socket takes it at once.
    pub(crate) fn close_now(&mut self) {
        let _ = dbio_core::transport::poll_once(self.close());
    }
}

/// How often a statement is described afresh before its error is returned.
const STALE_TRIES: u32 = 4;

/// Whether an error met before a cached statement began to run says that
/// what is cached no longer holds.
pub(crate) fn stale(e: &DbError) -> bool {
    // 26000: the prepared statement is gone (DISCARD ALL, a pooler).
    // 0A000: the result's shape changed under a cached plan. The message
    // says so, but in the server's language.
    // 08P01: an unnamed statement, bound for another number of columns.
    // Class 42: a column or an operator is not there for the types the
    // parameters had.
    matches!(&*e.code, "26000" | "0A000" | "08P01") || e.code.starts_with("42")
}

/// Whether a portal's RowDescription is the one `columns` was made from.
fn same_columns(body: &[u8], columns: &[Column]) -> bool {
    let mut r = Reader::new(body);
    if r.i16().map(i64::from) != Some(columns.len() as i64) {
        return false;
    }
    columns.iter().all(|c| {
        r.cstr() == Some(c.name.as_bytes())
            && r.u32() == Some(c.table_oid)
            && r.i16() == Some(c.column_id)
            && r.u32() == Some(c.type_oid)
            && r.i16().is_some()
            && r.i32().is_some()
            && r.i16() == Some(c.format as i16)
    })
}

/// The columns of a RowDescription. A statement's names no formats: they
/// are the ones it will be asked for. A portal's (`bound`) are what comes.
fn parse_row_description(body: &[u8], bound: bool) -> Option<Box<[Column]>> {
    let mut r = Reader::new(body);
    let n = r.i16()?;
    let mut cols = Vec::with_capacity(n.max(0) as usize);
    for _ in 0..n.max(0) {
        let name = std::str::from_utf8(r.cstr()?).ok()?.into();
        let table_oid = r.u32()?;
        let column_id = r.i16()?;
        let type_oid = r.u32()?;
        let _typlen = r.i16()?;
        let _typmod = r.i32()?;
        let format = r.i16()?;
        let binary = if bound { format == 1 } else { binary_result(type_oid) };
        let format = if binary { Format::Binary } else { Format::Text };
        cols.push(Column { name, type_oid, table_oid, column_id, format });
    }
    Some(cols.into_boxed_slice())
}

/// A statement to run, as [`ToStatement`] names it.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub enum StatementRef<'a> {
    /// SQL text, cached by the connection.
    Sql(&'a str),
    /// A statement from `prepare`.
    Prepared(Statement),
}

/// What can name a statement to run: SQL text, cached by the connection, or
/// a [`Statement`] from `prepare`.
pub trait ToStatement {
    #[doc(hidden)]
    fn statement(&self) -> StatementRef<'_>;
}

impl ToStatement for str {
    #[inline]
    fn statement(&self) -> StatementRef<'_> {
        StatementRef::Sql(self)
    }
}

impl ToStatement for String {
    #[inline]
    fn statement(&self) -> StatementRef<'_> {
        StatementRef::Sql(self)
    }
}

impl ToStatement for Statement {
    #[inline]
    fn statement(&self) -> StatementRef<'_> {
        StatementRef::Prepared(*self)
    }
}

/// The rows of a query over any transport, read as they are asked for.
/// Where an owned query stream is: [`RawRows`] without the borrow, so a
/// stream can own its connection and read a result that never ends, as a
/// changefeed's does.
#[derive(Debug)]
pub(crate) struct StreamState {
    slot: u32,
    pub(crate) done: bool,
    affected: u64,
    err: Option<Error>,
}

impl StreamState {
    pub(crate) fn new(slot: u32) -> Self {
        Self { slot, done: false, affected: 0, err: None }
    }

    /// The next row; `None` at the end of the result, or when `deadline`
    /// passes first (then `done` stays false).
    pub(crate) async fn next<'a, S: Connect>(
        &mut self,
        conn: &'a mut Core<S>,
        deadline: Option<Instant>,
    ) -> Result<Option<Row<'a>>> {
        if self.done {
            return match self.err.take() {
                Some(e) => Err(e),
                None => Ok(None),
            };
        }
        conn.check()?;
        loop {
            let (tag, s, e) = match conn.recv_by(deadline).await {
                Ok(Some(m)) => m,
                Ok(None) => return Ok(None),
                Err(e) => {
                    self.done = true;
                    return Err(e);
                }
            };
            match tag {
                b'D' => {
                    let info = conn.cache.info(self.slot)?;
                    let body = conn.io.body(s, e);
                    if let Err(err) = split_data_row(body, info.columns.len(), &mut conn.spans) {
                        conn.broken = true;
                        self.done = true;
                        return Err(err);
                    }
                    return Ok(Some(Row { body, spans: &conn.spans, columns: &info.columns }));
                }
                b'C' => self.affected = proto::rows_affected(conn.body(s, e)),
                b'I' | b's' => {}
                b'E' => {
                    let err = DbError::parse(conn.body(s, e));
                    self.err = Some(Error::Db(Box::new(err)));
                }
                b'Z' => {
                    conn.status = conn.body(s, e).first().copied().unwrap_or(b'I');
                    self.done = true;
                    return match self.err.take() {
                        Some(e) => Err(e),
                        None => Ok(None),
                    };
                }
                _ => {
                    conn.broken = true;
                    self.done = true;
                    return Err(Error::Protocol("unexpected message in a result"));
                }
            }
        }
    }

    pub(crate) fn columns<'a, S>(&self, conn: &'a Core<S>) -> &'a [Column] {
        conn.cache.info(self.slot).map_or(&[], |i| &i.columns)
    }

    pub(crate) fn rows_affected(&self) -> u64 {
        self.affected
    }
}

pub(crate) struct RawRows<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    slot: u32,
    pub(crate) done: bool,
    affected: u64,
    err: Option<Error>,
}

impl<'c, S: Connect> RawRows<'c, S> {
    pub(crate) fn new(conn: &'c mut Core<S>, slot: u32) -> Self {
        Self { conn, slot, done: false, affected: 0, err: None }
    }

    #[inline]
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        if self.done {
            return match self.err.take() {
                Some(e) => Err(e),
                None => Ok(None),
            };
        }
        loop {
            let (tag, s, e) = match self.conn.recv().await {
                Ok(m) => m,
                Err(e) => {
                    self.done = true;
                    return Err(e);
                }
            };
            match tag {
                b'D' => {
                    let conn = &mut *self.conn;
                    let info = conn.cache.info(self.slot)?;
                    let body = conn.io.body(s, e);
                    if let Err(err) = split_data_row(body, info.columns.len(), &mut conn.spans) {
                        conn.broken = true;
                        self.done = true;
                        return Err(err);
                    }
                    return Ok(Some(Row { body, spans: &conn.spans, columns: &info.columns }));
                }
                b'C' => self.affected = proto::rows_affected(self.conn.body(s, e)),
                b'I' | b's' => {}
                b'E' => {
                    let err = DbError::parse(self.conn.body(s, e));
                    self.err = Some(Error::Db(Box::new(err)));
                }
                b'Z' => {
                    self.conn.status = self.conn.body(s, e).first().copied().unwrap_or(b'I');
                    self.done = true;
                    return match self.err.take() {
                        Some(e) => Err(e),
                        None => Ok(None),
                    };
                }
                _ => {
                    self.conn.broken = true;
                    self.done = true;
                    return Err(Error::Protocol("unexpected message in a result"));
                }
            }
        }
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.conn.cache.info(self.slot).map_or(&[], |i| &i.columns)
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.affected)
    }

    pub(crate) fn rows_affected(&self) -> u64 {
        self.affected
    }

    /// What dropping unread rows does without waiting: the rest of the
    /// result is skipped on the way to the connection's next reply.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if !self.done {
            self.done = true;
            self.conn.owed += 1;
        }
    }
}
