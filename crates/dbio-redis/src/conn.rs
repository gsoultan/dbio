//! The protocol core, written once and generic over the transport: the
//! blocking and kinetio front ends both drive it.

use crate::cache::Cache;
use crate::cluster::Encoded;
use crate::config::{Config, Host};
use crate::error::{Error, Result, ServerError};
use crate::io::Io;
use crate::resp::{self, Args, FromReply, Reply};
use dbio_core::connect::Connect;
use std::time::Duration;

/// How many large arguments of one command are sent from where they lie;
/// more are copied.
pub(crate) const BIG_SLOTS: usize = 4;

/// Which kinds of subscription a subscriber used, to undo on drop.
pub(crate) const SUB_CHANNELS: u8 = 1;
pub(crate) const SUB_PATTERNS: u8 = 2;
pub(crate) const SUB_SHARDS: u8 = 4;

pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    pub(crate) resp3: bool,
    /// Replies of work dropped unfinished, read and discarded before the
    /// next command.
    pub(crate) owed: u32,
    /// The subscription kinds of a subscriber still subscribed, or dropped
    /// with its unsubscribes queued.
    pub(crate) subscribed: u8,
    pub(crate) broken: bool,
    pub(crate) version: String,
    pub(crate) io_timeout: Option<Duration>,
    cur_timeout: Option<Duration>,
    /// The database selected at login.
    pub(crate) db: u32,
    /// Replies kept on this side, with `CLIENT TRACKING` on.
    pub(crate) cache: Option<Box<Cache>>,
    /// Where a cached command is encoded.
    cbuf: Vec<u8>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("resp3", &self.resp3)
            .field("version", &self.version)
            .field("broken", &self.broken)
            .finish_non_exhaustive()
    }
}

/// Who a connection logs in as.
#[derive(Clone, Copy)]
pub(crate) struct Login<'a> {
    pub(crate) user: Option<&'a str>,
    pub(crate) password: Option<&'a str>,
    pub(crate) db: u32,
    pub(crate) name: Option<&'a str>,
    pub(crate) protocol: u8,
}

impl<'a> Login<'a> {
    pub(crate) fn of(config: &'a Config) -> Self {
        Login {
            user: config.user.as_deref(),
            password: config.password.as_deref(),
            db: config.db,
            name: config.client_name.as_deref(),
            protocol: config.protocol,
        }
    }
}

async fn open<S: Connect>(config: &Config, host: &Host) -> Result<S> {
    match host {
        Host::Tcp(h, port) => Ok(S::connect_tcp(h, *port, config.connect_timeout).await?),
        #[cfg(unix)]
        Host::Unix(path) => Ok(S::connect_unix(path).await?),
        #[cfg(not(unix))]
        Host::Unix(_) => Err(Error::Config("Unix sockets are not supported on this platform")),
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, host: &Host, sock: S) -> Result<S> {
    use crate::config::Tls;
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let Host::Tcp(host, _) = host else { return Err(Error::Config("TLS needs a TCP connection")) };
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        Tls::VerifyCa => TlsMode::VerifyCa,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions {
        mode,
        root_cert: config.tls_ca.clone(),
        client_cert: config.tls_cert.clone(),
        client_key: config.tls_key.clone(),
    };
    sock.start_tls(&options, host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Io(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "TLS handshake failed: the server's certificate or the handshake was refused",
        )),
        TlsError::Io(e) => Error::Io(e),
    })
}

impl<S: Connect> Core<S> {
    /// Connects to the server the config names: through its sentinels if
    /// it has some, else to the first of its hosts that answers.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        if config.sentinel.is_some() {
            return Self::via_sentinel(config).await;
        }
        if config.hosts.len() <= 1 {
            return Self::connect_at(config, &config.host, Login::of(config)).await;
        }
        let mut last = Error::Config("no host to connect to");
        for (h, p) in &config.hosts {
            match Self::connect_at(config, &Host::Tcp(h.clone(), *p), Login::of(config)).await {
                Ok(c) => return Ok(c),
                // A refused login is the same on every host.
                Err(e @ Error::Server(_)) => return Err(e),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Asks the sentinels where the master (or a replica) is, connects to
    /// it, and checks its role: a few rounds, for a failover under way.
    async fn via_sentinel(config: &Config) -> Result<Self> {
        let Some(sentinel) = &config.sentinel else { return Err(Error::Config("no sentinel")) };
        let login = Login {
            user: sentinel.user.as_deref(),
            password: sentinel.password.as_deref(),
            db: 0,
            name: None,
            protocol: config.protocol,
        };
        let want = if sentinel.replica { "slave" } else { "master" };
        let mut last = Error::Config("no sentinel answered");
        for round in 0..5u32 {
            if round > 0 {
                S::sleep(Duration::from_millis(250 << round.min(3))).await;
            }
            for (h, p) in config.tcp_hosts() {
                let mut s = match Self::connect_at(config, &Host::Tcp(h, p), login).await {
                    Ok(s) => s,
                    Err(e) => {
                        last = e;
                        continue;
                    }
                };
                let addr = if sentinel.replica {
                    s.sentinel_replica(&sentinel.master, round).await
                } else {
                    s.cmd::<Option<(String, String)>, _>(&(
                        "SENTINEL",
                        "GET-MASTER-ADDR-BY-NAME",
                        sentinel.master.as_str(),
                    ))
                    .await
                    .map(|a| a.and_then(|(h, p)| Some((h, p.parse::<u16>().ok()?))))
                };
                s.close_now();
                let (host, port) = match addr {
                    Ok(Some(a)) => a,
                    Ok(None) => {
                        last = Error::Config("the sentinels know no server of that name and role");
                        continue;
                    }
                    Err(e) => {
                        last = e;
                        continue;
                    }
                };
                let mut c = match Self::connect_at(config, &Host::Tcp(host, port), Login::of(config)).await {
                    Ok(c) => c,
                    Err(e @ Error::Server(_)) => return Err(e),
                    Err(e) => {
                        last = e;
                        continue;
                    }
                };
                match c.cmd::<crate::resp::Reply, _>(&("ROLE",)).await {
                    Ok(r) if r.get(0).and_then(|v| v.as_bytes()) == Some(want.as_bytes()) => return Ok(c),
                    Ok(_) => {
                        last = Error::Config("the server the sentinels named has another role: a failover under way")
                    }
                    Err(e) => last = e,
                }
                c.close_now();
            }
        }
        Err(last)
    }

    /// A replica of `master` the sentinel sees up, picked by `round` and
    /// the clock.
    async fn sentinel_replica(&mut self, master: &str, round: u32) -> Result<Option<(String, u16)>> {
        let r: crate::resp::Reply = self.cmd(&("SENTINEL", "REPLICAS", master)).await?;
        let mut up: Vec<(String, u16)> = Vec::new();
        for rep in r.iter() {
            let field = |k: &str| rep.field(k).and_then(|v| v.as_str());
            let flags = field("flags").unwrap_or_default();
            if flags.split(',').any(|f| matches!(f, "s_down" | "o_down" | "disconnected")) {
                continue;
            }
            if let (Some(ip), Some(port)) = (field("ip"), field("port").and_then(|p| p.parse().ok())) {
                up.push((ip.to_string(), port));
            }
        }
        if up.is_empty() {
            return Ok(None);
        }
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos())
            .wrapping_add(round);
        let i = seed as usize % up.len();
        Ok(up.into_iter().nth(i))
    }

    /// Connects to `host` and logs in as `login`.
    pub(crate) async fn connect_at(config: &Config, host: &Host, login: Login<'_>) -> Result<Self> {
        let mut stream: S = open(config, host).await?;
        stream.set_timeout(config.connect_timeout)?;
        #[cfg(feature = "tls")]
        if config.tls != crate::config::Tls::Off {
            stream = start_tls(config, host, stream).await?;
        }
        #[cfg(not(feature = "tls"))]
        if config.tls != crate::config::Tls::Off {
            return Err(Error::Config("TLS needs the tls feature"));
        }
        let mut c = Core {
            io: Io::new(stream),
            resp3: false,
            owed: 0,
            subscribed: 0,
            broken: false,
            version: String::new(),
            io_timeout: config.io_timeout,
            cur_timeout: config.connect_timeout,
            db: login.db,
            cache: None,
            cbuf: Vec::new(),
        };
        c.login(login).await?;
        c.io.max_reply = config.max_reply;
        c.set_timeout(config.io_timeout)?;
        Ok(c)
    }

    /// Logs in with `HELLO 3`, and selects the database in the same write;
    /// a server without `HELLO` (before Redis 6) the RESP2 way, `AUTH`,
    /// `CLIENT SETNAME` and `SELECT` in one write.
    async fn login(&mut self, config: Login<'_>) -> Result<()> {
        let user = config.user.unwrap_or("default");
        let name = config.name;
        if config.protocol == 3 {
            match (config.password, name) {
                (Some(p), Some(n)) => self.push(&("HELLO", 3u32, "AUTH", user, p, "SETNAME", n))?,
                (Some(p), None) => self.push(&("HELLO", 3u32, "AUTH", user, p))?,
                (None, Some(n)) => self.push(&("HELLO", 3u32, "SETNAME", n))?,
                (None, None) => self.push(&("HELLO", 3u32))?,
            }
            if config.db != 0 {
                self.push(&("SELECT", config.db))?;
            }
            self.io.flush().await?;
            let hello = self.read().await?;
            let r = Reply::new(self.io.body(hello.0, hello.1));
            let refused = match r.marker() {
                b'-' | b'!' => Some(ServerError::parse(r.as_bytes().unwrap_or_default())),
                _ => {
                    self.version = r.field("version").and_then(|v| v.as_str()).unwrap_or_default().to_owned();
                    None
                }
            };
            let select = if config.db != 0 { self.read_ok().await } else { Ok(()) };
            match refused {
                None => {
                    self.resp3 = true;
                    return select;
                }
                // Redis before 6 has no HELLO: log in the old way.
                Some(e) if e.kind == "ERR" && e.message.to_ascii_lowercase().contains("unknown command") => {}
                Some(e) => return Err(Error::Server(Box::new(e))),
            }
        }
        let mut n = 0;
        if let Some(p) = config.password {
            match config.user {
                Some(u) => self.push(&("AUTH", u, p))?,
                None => self.push(&("AUTH", p))?,
            }
            n += 1;
        }
        if let Some(name) = name {
            self.push(&("CLIENT", "SETNAME", name))?;
            n += 1;
        }
        if config.db != 0 {
            self.push(&("SELECT", config.db))?;
            n += 1;
        }
        if n == 0 {
            return Ok(());
        }
        self.io.flush().await?;
        let mut first = Ok(());
        for _ in 0..n {
            let r = self.read_ok().await;
            if first.is_ok() {
                first = r;
            }
        }
        first
    }
}

impl<S: dbio_core::transport::Transport> Core<S> {
    /// Writes a command into the write buffer, copying every argument.
    #[inline]
    pub(crate) fn push<A: Args + ?Sized>(&mut self, args: &A) -> Result<()> {
        resp::encode(&mut self.io.wbuf, &mut [], args).map(|_| ())
    }

    /// Reads the next reply that is not a push, which outside a subscriber
    /// is a message left over or an invalidation, not an answer.
    #[inline]
    pub(crate) async fn read(&mut self) -> Result<(usize, usize)> {
        loop {
            let r = self.io.read_reply().await;
            let (s, e) = match r {
                Ok(span) => span,
                Err(e) => return Err(self.fatal(e)),
            };
            if self.io.body(s, e).first() != Some(&b'>') {
                return Ok((s, e));
            }
            self.on_push(s, e);
        }
    }

    /// As [`read`](Self::read), for a reply that has arrived whole: `None`
    /// means the next one has to be waited for.
    #[cfg(feature = "kinetio")]
    pub(crate) fn read_buffered(&mut self) -> Result<Option<(usize, usize)>> {
        loop {
            match self.io.buffered_reply() {
                Ok(Some((s, e))) if self.io.body(s, e).first() == Some(&b'>') => self.on_push(s, e),
                Ok(span) => return Ok(span),
                Err(e) => return Err(self.fatal(e)),
            }
        }
    }

    /// A push between replies: an invalidation reaches the cache, the rest
    /// are dropped.
    #[cold]
    #[inline(never)]
    fn on_push(&mut self, s: usize, e: usize) {
        if let Some(c) = self.cache.as_mut() {
            c.invalidate(self.io.body(s, e));
        }
    }

    /// Reads the pushes that have arrived, without waiting for more: the
    /// invalidations a cache must see before it answers.
    async fn drain_pushes(&mut self) -> Result<()>
    where
        S: Connect,
    {
        loop {
            match self.io.poll_arrived() {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                Err(e) => return Err(self.fatal(e)),
            }
            let (s, e) = match self.io.read_reply().await {
                Ok(span) => span,
                Err(e) => return Err(self.fatal(e)),
            };
            let body = self.io.body(s, e);
            if body.first() != Some(&b'>') {
                return Err(self.fatal(Error::Protocol("a reply nothing asked for")));
            }
            if let Some(c) = self.cache.as_mut() {
                c.invalidate(body);
            }
        }
    }

    /// Turns client-side caching on: `CLIENT TRACKING ON`, and a cache of
    /// up to `entries` replies, none over `max_reply` bytes.
    pub(crate) async fn enable_cache(&mut self, entries: usize, max_reply: usize) -> Result<()>
    where
        S: Connect,
    {
        if !self.resp3 {
            return Err(Error::Usage("client-side caching needs RESP3, from Redis 6 on"));
        }
        self.cmd::<(), _>(&("CLIENT", "TRACKING", "ON")).await?;
        self.cache = Some(Box::new(Cache::new(entries, max_reply)));
        Ok(())
    }

    pub(crate) async fn disable_cache(&mut self) -> Result<()>
    where
        S: Connect,
    {
        if self.cache.take().is_some() {
            self.cmd::<(), _>(&("CLIENT", "TRACKING", "OFF")).await?;
        }
        Ok(())
    }

    /// Runs a read-only command through the cache: its reply from memory
    /// if the cache holds it and no invalidation has come for its key,
    /// else from the server, then kept.
    pub(crate) async fn cached<A: Args + ?Sized>(&mut self, args: &A) -> Result<&[u8]>
    where
        S: Connect,
    {
        self.check().await?;
        if self.cache.is_none() {
            return Err(Error::Usage("caching is off: call enable_cache first"));
        }
        self.drain_pushes().await?;
        let mut cbuf = std::mem::take(&mut self.cbuf);
        cbuf.clear();
        let mut big: [(usize, &[u8]); BIG_SLOTS] = [(0, &[]); BIG_SLOTS];
        let enc = resp::encode(&mut cbuf, &mut big, args);
        let key = match enc {
            Ok(0) => {
                Encoded { buf: &cbuf, big: &[] }.key_index().and_then(|i| Encoded { buf: &cbuf, big: &[] }.arg_range(i))
            }
            Ok(_) => {
                self.cbuf = cbuf;
                return Err(Error::Usage("a cached command has no argument of 64 KiB or more"));
            }
            Err(e) => {
                self.cbuf = cbuf;
                return Err(e);
            }
        };
        let Some((ks, ke)) = key else {
            self.cbuf = cbuf;
            return Err(Error::Usage("a cached command reads a key"));
        };
        let k = cbuf.get(ks..ke).unwrap_or_default();
        let hit = self.cache.as_mut().is_some_and(|c| c.get(k, &cbuf).is_some());
        if hit {
            if let Some(c) = self.cache.as_mut() {
                c.stats.hits += 1;
            }
            self.cbuf = cbuf;
            let k = self.cbuf.get(ks..ke).unwrap_or_default();
            return Ok(self.cache.as_mut().and_then(|c| c.get(k, &self.cbuf)).unwrap_or_default());
        }
        if !self.io.wbuf.is_empty() {
            let w = self.io.flush().await;
            if let Err(e) = w {
                self.cbuf = cbuf;
                return Err(self.fatal(e));
            }
        }
        self.io.wbuf.extend_from_slice(&cbuf);
        let r = self.send_and_read(&[], 0).await;
        let (s, e) = match r {
            Ok(span) => span,
            Err(err) => {
                self.cbuf = cbuf;
                return Err(err);
            }
        };
        let body = self.io.body(s, e);
        if let Some(c) = self.cache.as_mut() {
            c.put(cbuf.get(ks..ke).unwrap_or_default(), &cbuf, body);
        }
        self.cbuf = cbuf;
        Ok(self.io.body(s, e))
    }

    /// Reads a reply and fails on an error reply.
    async fn read_ok(&mut self) -> Result<()> {
        let (s, e) = self.read().await?;
        error_of(self.io.body(s, e)).map_or(Ok(()), Err)
    }

    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.broken = true;
            self.io.wbuf.clear();
        }
        e
    }

    /// Whether the connection can take a command: closed and abandoned
    /// exchanges are refused, and work dropped unfinished is settled.
    #[inline]
    pub(crate) async fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.broken = true;
        }
        if self.broken {
            return Err(Error::Closed);
        }
        if self.owed > 0 || self.subscribed != 0 {
            self.settle().await?;
        }
        Ok(())
    }

    /// Sends what was queued and reads the replies owed, so the connection
    /// is idle.
    pub(crate) async fn settle(&mut self) -> Result<()> {
        if self.broken {
            return Err(Error::Closed);
        }
        if self.subscribed != 0 {
            if !self.resp3 {
                // RESP2 has a subscriber's replies look like any other.
                self.broken = true;
                return Err(Error::Closed);
            }
            // Their confirmations, and any message still on its way, are
            // pushes, which reading skips.
            let kinds = std::mem::take(&mut self.subscribed);
            for (bit, cmd) in
                [(SUB_CHANNELS, "UNSUBSCRIBE"), (SUB_PATTERNS, "PUNSUBSCRIBE"), (SUB_SHARDS, "SUNSUBSCRIBE")]
            {
                if kinds & bit != 0 {
                    self.push(&(cmd,))?;
                }
            }
            // A PING's answer is the one non-push that follows them all.
            self.push(&("PING",))?;
            self.owed += 1;
        }
        if !self.io.wbuf.is_empty() {
            let r = self.io.flush().await;
            r.map_err(|e| self.fatal(e))?;
        }
        while self.owed > 0 {
            self.read().await?;
            self.owed -= 1;
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    pub(crate) fn is_idle(&self) -> bool {
        !self.broken && self.owed == 0 && self.subscribed == 0 && self.io.wbuf.is_empty() && !self.io.interrupted
    }

    pub(crate) fn set_timeout(&mut self, d: Option<Duration>) -> Result<()>
    where
        S: Connect,
    {
        if self.cur_timeout != d {
            self.io.stream.set_timeout(d)?;
            self.cur_timeout = d;
        }
        Ok(())
    }

    /// Runs one command: one write, one round trip.
    #[inline]
    pub(crate) async fn command<A: Args + ?Sized>(&mut self, args: &A) -> Result<(usize, usize)> {
        self.check().await?;
        let mut big: [(usize, &[u8]); BIG_SLOTS] = [(0, &[]); BIG_SLOTS];
        let nbig = match resp::encode(&mut self.io.wbuf, &mut big, args) {
            Ok(n) => n,
            Err(e) => {
                self.io.wbuf.clear();
                return Err(e);
            }
        };
        self.send_and_read(big.get(..nbig).unwrap_or_default(), 0).await
    }

    /// Sends the write buffer, the large arguments after their places, and
    /// reads the last of `skip + 1` replies, failing on an error reply.
    #[inline]
    async fn send_and_read(&mut self, big: &[(usize, &[u8])], skip: u32) -> Result<(usize, usize)> {
        let w = if big.is_empty() { self.io.flush().await } else { self.io.flush_with(big).await };
        w.map_err(|e| self.fatal(e))?;
        for _ in 0..skip {
            self.read().await?;
        }
        let (s, e) = self.read().await?;
        match error_of(self.io.body(s, e)) {
            Some(err) => Err(err),
            None => Ok((s, e)),
        }
    }

    /// Runs a command already encoded into `buf`, which takes the write
    /// buffer's place: the buffers are swapped, not copied.
    #[inline]
    pub(crate) async fn command_encoded(
        &mut self,
        buf: &mut Vec<u8>,
        big: &[(usize, &[u8])],
    ) -> Result<(usize, usize)> {
        self.check().await?;
        if !self.io.wbuf.is_empty() {
            let w = self.io.flush().await;
            w.map_err(|e| self.fatal(e))?;
        }
        std::mem::swap(&mut self.io.wbuf, buf);
        buf.clear();
        self.send_and_read(big, 0).await
    }

    /// Runs a command after `ASKING`, in one write: a cluster's answer to
    /// a slot being moved.
    pub(crate) async fn command_asking<A: Args + ?Sized>(&mut self, args: &A) -> Result<(usize, usize)> {
        self.check().await?;
        self.push(&("ASKING",))?;
        let mut big: [(usize, &[u8]); BIG_SLOTS] = [(0, &[]); BIG_SLOTS];
        let nbig = match resp::encode(&mut self.io.wbuf, &mut big, args) {
            Ok(n) => n,
            Err(e) => {
                self.io.wbuf.clear();
                return Err(e);
            }
        };
        self.send_and_read(big.get(..nbig).unwrap_or_default(), 1).await
    }

    #[inline]
    pub(crate) async fn cmd<'c, T: FromReply<'c>, A: Args + ?Sized>(&'c mut self, args: &A) -> Result<T> {
        let (s, e) = self.command(args).await?;
        T::from_reply(Reply::new(self.io.body(s, e)))
    }

    /// Whether the connection looks usable, with no round trip: nothing
    /// unread on the socket and no hang-up.
    pub(crate) fn check_conn(&mut self) -> bool
    where
        S: Connect,
    {
        if self.broken || self.io.interrupted || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.broken = true;
        }
        !self.broken
    }

    pub(crate) async fn close(&mut self) -> Result<()>
    where
        S: Connect,
    {
        if !self.broken {
            self.broken = true;
            self.io.wbuf.clear();
            if !self.io.interrupted {
                let _ = self.push(&("QUIT",));
                let _ = self.io.flush().await;
            }
            self.io.stream.shutdown();
        }
        Ok(())
    }

    pub(crate) fn close_now(&mut self)
    where
        S: Connect,
    {
        let _ = dbio_core::transport::poll_once(self.close());
    }
}

/// The error a reply is, if it is one.
#[inline]
pub(crate) fn error_of(body: &[u8]) -> Option<Error> {
    match body.first() {
        Some(b'-') | Some(b'!') => Some(Error::server(Reply::new(body).as_bytes().unwrap_or_default())),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Pipelines and MULTI/EXEC.

/// Where a sent pipeline's replies stand.
pub(crate) struct RawReplies<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    /// Replies not yet read.
    pub(crate) left: u32,
    /// For a transaction: the `EXEC` reply's span and where its next element
    /// starts.
    pub(crate) exec: Option<(usize, usize, usize)>,
}

impl<S: Connect> Core<S> {
    /// Starts a pipeline: settles the connection, and marks where its
    /// commands start in the write buffer; a transaction's `MULTI` goes
    /// first.
    pub(crate) async fn pipe_start(&mut self, atomic: bool) -> Result<usize> {
        self.check().await?;
        let mark = self.io.wbuf.len();
        if atomic {
            self.push(&("MULTI",))?;
        }
        Ok(mark)
    }

    /// Sends a pipeline of `n` commands queued from `mark`, ended by `EXEC`
    /// if `atomic`.
    pub(crate) async fn pipe_send(&mut self, mark: usize, n: u32, atomic: bool) -> Result<RawReplies<'_, S>> {
        if n == 0 {
            self.io.wbuf.truncate(mark);
            return Ok(RawReplies { core: self, left: 0, exec: None });
        }
        if atomic {
            self.push(&("EXEC",))?;
        }
        let w = self.io.flush().await;
        w.map_err(|e| self.fatal(e))?;
        if !atomic {
            return Ok(RawReplies { core: self, left: n, exec: None });
        }
        // MULTI's OK, each command's QUEUED, then EXEC's array.
        let mut queued: Option<Box<ServerError>> = None;
        for _ in 0..=n {
            let (s, e) = self.read().await?;
            if let Some(Error::Server(err)) = error_of(self.io.body(s, e)) {
                queued.get_or_insert(err);
            }
        }
        let (s, e) = self.read().await?;
        let r = Reply::new(self.io.body(s, e));
        match r.marker() {
            b'-' | b'!' => {
                let exec = ServerError::parse(r.as_bytes().unwrap_or_default());
                return Err(Error::TxAborted(Some(queued.unwrap_or_else(|| Box::new(exec)))));
            }
            _ if r.is_null() => return Err(Error::TxAborted(None)),
            b'*' if r.len() == n as usize => {}
            _ => return Err(self.fatal(Error::Protocol("EXEC answered with something other than its results"))),
        }
        let first = e - s - r.raw().len() + header_len(r.raw());
        Ok(RawReplies { core: self, left: n, exec: Some((s, e, s + first)) })
    }
}

/// The length of an element's first line, its CRLF included.
fn header_len(b: &[u8]) -> usize {
    b.iter().position(|&c| c == b'\r').map_or(b.len(), |i| i + 2)
}

impl<S: Connect> RawReplies<'_, S> {
    /// The next command's reply.
    #[inline]
    pub(crate) async fn next(&mut self) -> Result<Option<Reply<'_>>> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        let (s, e) = match &mut self.exec {
            Some((_, end, at)) => {
                let n = resp::element_len(self.core.io.body(*at, *end));
                let span = (*at, *at + n);
                *at += n;
                span
            }
            None => self.core.read().await?,
        };
        let body = self.core.io.body(s, e);
        match error_of(body) {
            Some(err) => Err(err),
            None => Ok(Some(Reply::new(body))),
        }
    }

    /// Reads and drops the replies left; the first error among them, if any.
    pub(crate) async fn finish(&mut self) -> Result<()> {
        let mut first = Ok(());
        while self.left > 0 {
            match self.next().await {
                Ok(_) => {}
                Err(e) if e.is_fatal() => return Err(e),
                Err(e) => {
                    if first.is_ok() {
                        first = Err(e)
                    }
                }
            }
        }
        first
    }

    /// Leaves the replies left to be read before the next command.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if self.exec.is_none() {
            self.core.owed += self.left;
        }
        self.left = 0;
    }
}

// ---------------------------------------------------------------------------
// Pub/sub.

/// What a subscriber received.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MessageKind {
    /// A message published to a channel subscribed to.
    Message,
    /// A message published to a channel matching a pattern subscribed to.
    PMessage,
    /// A message published to a shard channel subscribed to.
    SMessage,
    /// A subscription confirmed: `channel` is the channel or pattern,
    /// `count` how many subscriptions the connection now has.
    Subscribe,
    /// An unsubscription confirmed, as [`MessageKind::Subscribe`].
    Unsubscribe,
    /// A `PING`'s answer; `payload` is its text.
    Pong,
    /// A push of a kind not known here; the whole frame is in
    /// [`Message::reply`].
    Other,
}

/// A message a subscriber received, read in place.
#[derive(Clone, Copy, Debug)]
pub struct Message<'a> {
    /// What it is.
    pub kind: MessageKind,
    /// The channel, or for a (un)subscription the channel or pattern.
    pub channel: &'a [u8],
    /// The pattern matched, for [`MessageKind::PMessage`].
    pub pattern: Option<&'a [u8]>,
    /// What was published.
    pub payload: &'a [u8],
    /// For a (un)subscription, the subscriptions the connection now has.
    pub count: i64,
    /// The whole frame.
    pub reply: Reply<'a>,
}

impl<'a> Message<'a> {
    pub(crate) fn parse(body: &'a [u8]) -> Result<Self> {
        let reply = Reply::new(body);
        let mut m = Message { kind: MessageKind::Other, channel: &[], pattern: None, payload: &[], count: 0, reply };
        if !matches!(reply.marker(), b'>' | b'*') {
            m.kind = MessageKind::Pong;
            m.payload = reply.as_bytes().unwrap_or_default();
            return Ok(m);
        }
        let mut it = reply.iter();
        let kind = it.next().and_then(|k| k.as_bytes()).unwrap_or_default();
        let mut text = || it.next().and_then(|r| r.as_bytes()).unwrap_or_default();
        match kind {
            b"message" | b"smessage" => {
                m.kind = if kind == b"message" { MessageKind::Message } else { MessageKind::SMessage };
                m.channel = text();
                m.payload = text();
            }
            b"pmessage" => {
                m.kind = MessageKind::PMessage;
                m.pattern = Some(text());
                m.channel = text();
                m.payload = text();
            }
            b"subscribe" | b"psubscribe" | b"ssubscribe" | b"unsubscribe" | b"punsubscribe" | b"sunsubscribe" => {
                m.kind = if kind.ends_with(b"unsubscribe") { MessageKind::Unsubscribe } else { MessageKind::Subscribe };
                m.channel = text();
                m.count = reply.get(2).and_then(|r| r.as_i64()).unwrap_or(0);
            }
            b"pong" => {
                m.kind = MessageKind::Pong;
                m.payload = text();
            }
            _ => {}
        }
        Ok(m)
    }
}

impl<S: Connect> Core<S> {
    /// Sends a (un)subscription; its confirmation comes as a message.
    pub(crate) async fn sub_send<A: Args + ?Sized>(&mut self, cmd: &str, args: &A, kind: u8, sub: bool) -> Result<()> {
        if self.broken || self.io.interrupted {
            self.broken = true;
            return Err(Error::Closed);
        }
        if sub && args.count() == 0 {
            return Err(Error::Usage("subscribe to at least one channel"));
        }
        if sub {
            self.subscribed |= kind;
        }
        self.push(&(cmd, args))?;
        let w = self.io.flush().await;
        w.map_err(|e| self.fatal(e))
    }

    /// The next message, waiting at most `timeout` (`None`: the connection's
    /// I/O timeout). `Ok(None)` if the wait ran out: the connection is fine.
    pub(crate) async fn next_message(&mut self, timeout: Option<Duration>) -> Result<Option<(usize, usize)>> {
        if self.broken || self.io.interrupted {
            self.broken = true;
            return Err(Error::Closed);
        }
        let want = timeout.or(self.io_timeout);
        self.set_timeout(want)?;
        let r = self.io.read_reply().await;
        let io_timeout = self.io_timeout;
        let restore = self.set_timeout(io_timeout);
        match r {
            Ok((s, e)) => {
                restore?;
                if let Some(err) = error_of(self.io.body(s, e)) {
                    return Err(err);
                }
                Ok(Some((s, e)))
            }
            Err(e) if timeout.is_some() && Io::<S>::is_timeout(&e) => {
                restore?;
                Ok(None)
            }
            Err(e) => Err(self.fatal(e)),
        }
    }
}
