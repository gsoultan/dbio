//! The connection: the hello, the login, commands and their replies,
//! cursors and writes.
//!
//! Every command is one OP_MSG and its reply one OP_MSG, read whole into
//! the connection's buffer; documents are read from there in place. A
//! cursor dropped before its end is killed with the next request, in the
//! same write, so dropping one costs no round trip of its own.

use crate::auth::{self, Hash, Scram};
use crate::bson::{Array, Doc, DocBuf, DocIter, Document, ToBson, Writer, iter_at};
use crate::config::{Compressor, Config, Mechanism, ReadMode, Tls, W};
use crate::error::{DbError, Error, Labels, Result, WriteError, code};
use crate::io::{BUF_KEEP, HEADER, Io};
use crate::options::{FindOptions, ServerInfo, TransactionOptions, UpdateOptions, UpdateResult};
use crate::topology::Hello;
use dbio_core::connect::Connect;
use dbio_core::saslprep;
use std::time::{Duration, Instant};

const OP_MSG: i32 = 2013;
const OP_COMPRESSED: i32 = 2012;
const FLAG_CHECKSUM: u32 = 1;
const FLAG_MORE_TO_COME: u32 = 1 << 1;
/// The oldest server spoken to: MongoDB 4.2.
const MIN_WIRE_VERSION: i32 = 8;

/// Which concern a command carries from the configuration.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Concern {
    None,
    Read,
    Write,
    /// A write the server can be asked again without applying it twice:
    /// it carries the session and a transaction number when writes are
    /// retried.
    RetryWrite,
}

/// Whether a failed command is sent once more, on a new connection.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Retry {
    No,
    Read,
    Write,
}

/// Where the connection's session stands with a transaction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Txn {
    None,
    /// Started, no command sent in it yet.
    Starting,
    Active,
}

pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    req: i32,
    broken: bool,
    /// The reply's body document, at `io.buf[body.0..body.1]`.
    body: (usize, usize),
    pub(crate) server: ServerInfo,
    /// A cursor to kill with the next request, and its namespace.
    pub(crate) kill_id: i64,
    pub(crate) kill_ns: String,
    /// The request id of a kill written ahead of the request: its reply
    /// comes first.
    kill_req: i32,
    /// The namespace of the cursor being read, `db.collection`.
    pub(crate) cur_ns: String,
    wc: Option<DocBuf>,
    rc: Option<DocBuf>,
    pub(crate) default_db: String,
    /// Whether the server offers SCRAM-SHA-256 for the user.
    sha256: bool,
    /// The configuration it was opened with, for a change stream that
    /// resumes on a new connection, and a retry.
    pub(crate) config: Option<std::sync::Arc<Config>>,
    /// The server session's id, made when the connection opens where the
    /// server keeps sessions.
    pub(crate) lsid: [u8; 16],
    pub(crate) sessions: bool,
    /// The session's last transaction number: each retryable write and
    /// each transaction takes the next.
    pub(crate) txn_number: i64,
    pub(crate) txn: Txn,
    /// The transaction's read concern level, and the write concern its
    /// commit carries, as a document; empty for the connection's own.
    txn_rc: String,
    txn_wc: Vec<u8>,
    /// The number of a transaction dropped before its end, aborted with the
    /// next request; 0 for none.
    pub(crate) owed_abort: i64,
    abort_req: i32,
    /// Whether writes carry the session, to be retried.
    retry_writes: bool,
    /// Whether the last command written carries it.
    retry_armed: bool,
    /// `$readPreference`, sent with reads where the server needs one.
    rp: Option<DocBuf>,
    /// What the hello said of the replica set, and how fast it came.
    pub(crate) topo: Hello,
    pub(crate) rtt: Duration,
    pub(crate) probed: Instant,
    /// The compression the server agreed to, used once logged in.
    agreed: Option<Compressor>,
    /// GridFS: an upload's bytes not yet sent, and a bucket's collection
    /// names, kept for the next.
    pub(crate) grid: Vec<u8>,
    pub(crate) grid_files: String,
    /// The host this connection was opened to, as named: a Kerberos
    /// login names the service on it.
    #[cfg(feature = "gssapi")]
    host: String,
    pub(crate) grid_chunks: String,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn").field("server", &self.server).field("broken", &self.broken).finish_non_exhaustive()
    }
}

/// Starts a message: header, flags and the body section's kind.
#[inline]
fn header(wbuf: &mut Vec<u8>, req: i32, flags: u32) -> usize {
    let start = wbuf.len();
    wbuf.extend_from_slice(&[0; 4]);
    wbuf.extend_from_slice(&req.to_le_bytes());
    wbuf.extend_from_slice(&0i32.to_le_bytes());
    wbuf.extend_from_slice(&OP_MSG.to_le_bytes());
    wbuf.extend_from_slice(&flags.to_le_bytes());
    wbuf.push(0);
    start
}

/// The reply document at `body` in `buf`.
#[inline]
fn doc_at(buf: &[u8], body: (usize, usize)) -> Doc<'_> {
    buf.get(body.0..body.1).and_then(|b| Doc::from_bytes(b).ok()).unwrap_or_default()
}

/// Where `inner`, a slice of `outer`, lies in it.
#[inline]
fn offset(outer: &[u8], inner: &[u8]) -> (usize, usize) {
    let s = (inner.as_ptr() as usize).wrapping_sub(outer.as_ptr() as usize);
    (s, s + inner.len())
}

fn signed(n: u64, w: &mut Writer<'_>) -> i64 {
    match i64::try_from(n) {
        Ok(v) => v,
        Err(_) => {
            w.fail("a count beyond the range of a BSON long");
            0
        }
    }
}

/// A command's failure from its reply, if `ok` is not 1.
fn command_error(d: Doc<'_>) -> Option<Error> {
    let ok = match d.value("ok") {
        Ok(Some(v)) => v.as_f64() == Some(1.0) || v == crate::bson::Bson::Boolean(true),
        _ => false,
    };
    if ok {
        return None;
    }
    let code = d.get::<Option<i32>>("code").ok().flatten().unwrap_or(0);
    let code_name = d.get::<Option<&str>>("codeName").ok().flatten().unwrap_or("");
    let message = d.get::<Option<&str>>("errmsg").ok().flatten().unwrap_or("the command failed");
    let labels = labels_of(d);
    Some(Error::Db(Box::new(DbError { code, code_name: code_name.into(), message: message.into(), labels })))
}

/// The labels of a reply, `errorLabels`.
fn labels_of(d: Doc<'_>) -> Labels {
    let mut labels = Labels::default();
    if let Ok(Some(a)) = d.get::<Option<Array>>("errorLabels") {
        for l in a.iter_as::<&str>().flatten() {
            labels.add(l);
        }
    }
    labels
}

/// Whether a write that failed with `e` may be sent again: the server
/// says so with a label (4.4 and later), or, on 4.2, the network failed or
/// the code is one of a stepping down.
fn retryable_write(e: &Error, wire: i32) -> bool {
    match e {
        Error::Io(_) => true,
        Error::Write(w) if !w.write_concern => false,
        _ if wire >= 9 => e.labels().has(Labels::RETRYABLE_WRITE_ERROR),
        _ => e.is_retryable(),
    }
}

/// Writes the session id, `lsid: { id: UUID }`.
#[inline]
fn write_lsid(w: &mut Writer<'_>, lsid: &[u8; 16]) {
    let s = w.open_document("lsid");
    w.binary("id", 4, lsid);
    w.close(s);
}

impl<S: Connect> Core<S> {
    // ---- connecting -------------------------------------------------------------

    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = if config.srv.is_empty() {
            Self::select_until(config, &config.hosts).await?
        } else {
            // The seed list, and options, from DNS: read again at each
            // connection, as they may change.
            let mut resolved = config.clone();
            crate::srv::resolve(&mut resolved)?;
            Self::select_until(&resolved, &resolved.hosts).await?
        };
        if let Err(e) = c.ready(config).await {
            c.close_now();
            return Err(e);
        }
        Ok(c)
    }

    /// Logs in on the server found, and settles what its commands carry.
    pub(crate) async fn ready(&mut self, config: &Config) -> Result<()> {
        self.login(config).await?;
        self.io.stream.set_timeout(config.io_timeout).map_err(Error::Io)?;
        // Compression starts after the login, which must not be compressed.
        self.io.compressor = self.agreed;
        self.server.compressor = self.agreed;
        let s = &self.server;
        let in_cluster = !s.set_name.is_empty() || s.is_mongos;
        if self.sessions {
            dbio_core::random::fill_random(&mut self.lsid).map_err(Error::Io)?;
            // A version 4 UUID.
            if let (Some(a), Some(b)) = (self.lsid.get(6).copied(), self.lsid.get(8).copied()) {
                if let Some(x) = self.lsid.get_mut(6) {
                    *x = a & 0x0f | 0x40;
                }
                if let Some(x) = self.lsid.get_mut(8) {
                    *x = b & 0x3f | 0x80;
                }
            }
        }
        self.retry_writes = config.retry_writes && self.sessions && in_cluster && config.w != Some(W::Nodes(0));
        let rp = &config.read_preference;
        let mode = if s.is_mongos {
            (rp.mode != ReadMode::Primary).then_some(rp.mode)
        } else if config.direct || !s.writable {
            // A server that is not the primary serves reads only to a
            // command that says a secondary will do.
            Some(if rp.mode == ReadMode::Primary { ReadMode::PrimaryPreferred } else { rp.mode })
        } else {
            None
        };
        self.rp = match mode {
            None => None,
            Some(m) => {
                let mut buf = Vec::new();
                let mut w = Writer::new(&mut buf);
                let at = w.begin();
                w.string("mode", m.name());
                if s.is_mongos && m != ReadMode::Primary {
                    if !rp.tag_sets.is_empty() {
                        let a = w.open_array("tags");
                        for (k, set) in rp.tag_sets.iter().enumerate() {
                            let d = w.open_document(&k.to_string());
                            for (name, v) in set {
                                w.string(name, v);
                            }
                            w.close(d);
                        }
                        w.close(a);
                    }
                    if let Some(t) = rp.max_staleness {
                        w.int64("maxStalenessSeconds", t.as_secs().min(i64::MAX as u64) as i64);
                    }
                }
                w.end(at);
                w.result()?;
                Some(DocBuf::from_bytes(buf)?)
            }
        };
        self.config = Some(std::sync::Arc::new(config.clone()));
        Ok(())
    }

    /// Replaces the connection with a new one to the server the
    /// configuration finds now, keeping the session.
    #[cold]
    async fn reconnect(&mut self) -> Result<()> {
        let config = self.config.clone().ok_or(Error::Closed)?;
        let mut fresh = Self::connect_config(&config).await?;
        if self.sessions && fresh.sessions {
            fresh.lsid = self.lsid;
            fresh.txn_number = self.txn_number;
        }
        self.close_now();
        *self = fresh;
        Ok(())
    }

    /// Connects to one host and says hello.
    pub(crate) async fn open(config: &Config, host: &str, port: u16) -> Result<Self> {
        let mut stream = S::connect_tcp(host, port, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        if config.tls != Tls::Off {
            stream = start_tls(config, host, stream).await?;
        }
        let mut c = Core {
            io: Io::new(stream, config.max_message_size),
            req: 0,
            broken: false,
            body: (0, 0),
            server: ServerInfo::default(),
            kill_id: 0,
            kill_ns: String::new(),
            kill_req: 0,
            cur_ns: String::new(),
            wc: None,
            rc: None,
            default_db: config.default_db().into(),
            sha256: true,
            config: None,
            lsid: [0; 16],
            sessions: false,
            txn_number: 0,
            txn: Txn::None,
            txn_rc: String::new(),
            txn_wc: Vec::new(),
            owed_abort: 0,
            abort_req: 0,
            retry_writes: false,
            retry_armed: false,
            rp: None,
            topo: Hello::default(),
            rtt: Duration::ZERO,
            probed: Instant::now(),
            agreed: None,
            grid: Vec::new(),
            grid_files: String::new(),
            #[cfg(feature = "gssapi")]
            host: host.into(),
            grid_chunks: String::new(),
        };
        let t = Instant::now();
        if let Err(e) = c.hello(config).await {
            c.close_now();
            return Err(e);
        }
        c.probed = Instant::now();
        c.rtt = c.probed.saturating_duration_since(t);
        c.server.address = format!("{host}:{port}");
        c.wc = write_concern(config)?;
        if !config.read_concern.is_empty() {
            c.rc = Some(DocBuf::from_doc(&crate::doc! { "level": config.read_concern.as_str() })?);
        }
        Ok(c)
    }

    async fn hello(&mut self, config: &Config) -> Result<()> {
        let mechs_of = if config.user.is_empty() || config.mechanism.is_some() {
            String::new()
        } else {
            format!("{}.{}", config.auth_db(), config.user)
        };
        let mut legacy = false;
        loop {
            self.check()?;
            let start = self.command("admin", Concern::None, |w| {
                w.int32(if legacy { "isMaster" } else { "hello" }, 1);
                w.boolean("helloOk", true);
                let client = w.open_document("client");
                let driver = w.open_document("driver");
                w.string("name", "dbio");
                w.string("version", env!("CARGO_PKG_VERSION"));
                w.close(driver);
                let os = w.open_document("os");
                w.string("type", std::env::consts::OS);
                w.string("architecture", std::env::consts::ARCH);
                w.close(os);
                w.string("platform", "Rust");
                if !config.app_name.is_empty() {
                    let app = w.open_document("application");
                    w.string("name", &config.app_name);
                    w.close(app);
                }
                w.close(client);
                if !mechs_of.is_empty() {
                    w.string("saslSupportedMechs", &mechs_of);
                }
                if !config.compressors.is_empty() {
                    let a = w.open_array("compression");
                    for (k, c) in config.compressors.iter().enumerate() {
                        w.string(["0", "1", "2", "3"].get(k).copied().unwrap_or("4"), c.name());
                    }
                    w.close(a);
                }
            })?;
            match self.exchange(start).await {
                Err(e) if !legacy && e.code() == Some(code::COMMAND_NOT_FOUND) => legacy = true,
                Err(e) => return Err(e),
                Ok(()) => break,
            }
        }
        self.read_hello(config)
    }

    /// Says hello again on a connection that has said it already, without
    /// the client's metadata (which a server takes only once): for the
    /// monitor.
    pub(crate) async fn heartbeat(&mut self, config: &Config) -> Result<()> {
        self.check()?;
        let start = self.command("admin", Concern::None, |w| {
            w.int32("hello", 1);
            w.boolean("helloOk", true);
        })?;
        self.exchange(start).await?;
        self.read_hello(config)
    }

    /// Reads a hello reply.
    fn read_hello(&mut self, config: &Config) -> Result<()> {
        let d = doc_at(&self.io.buf, self.body);
        let s = &mut self.server;
        s.max_wire_version = d.get::<Option<i32>>("maxWireVersion")?.unwrap_or(0);
        if s.max_wire_version < MIN_WIRE_VERSION {
            return Err(Error::Unsupported("a server older than MongoDB 4.2"));
        }
        let size = |k: &str, default: usize| -> Result<usize> {
            Ok(d.get::<Option<i64>>(k)?.and_then(|n| usize::try_from(n).ok()).filter(|&n| n > 0).unwrap_or(default))
        };
        s.max_bson_object_size = size("maxBsonObjectSize", 16 << 20)?;
        s.max_message_size = size("maxMessageSizeBytes", 48_000_000)?;
        s.max_write_batch_size = size("maxWriteBatchSize", 100_000)?;
        s.is_mongos = d.get::<Option<&str>>("msg")? == Some("isdbgrid");
        s.writable =
            d.get::<Option<bool>>("isWritablePrimary")?.or(d.get::<Option<bool>>("ismaster")?).unwrap_or(false)
                || s.is_mongos;
        s.set_name = d.get::<Option<&str>>("setName")?.unwrap_or("").into();
        s.secondary = d.get::<Option<bool>>("secondary")?.unwrap_or(false);
        s.logical_session_timeout =
            d.get::<Option<i64>>("logicalSessionTimeoutMinutes")?.map(|m| Duration::from_secs(m.max(0) as u64 * 60));
        self.sessions = s.logical_session_timeout.is_some();
        self.agreed = match d.get::<Option<Array>>("compression")? {
            Some(a) => {
                config.compressors.iter().copied().find(|c| a.iter_as::<&str>().any(|n| n.ok() == Some(c.name())))
            }
            None => None,
        };
        // The replica set as this member sees it, for the server search.
        self.topo.read(d)?;
        self.sha256 = match d.get::<Option<Array>>("saslSupportedMechs")? {
            Some(a) => a.iter_as::<&str>().any(|m| matches!(m, Ok("SCRAM-SHA-256"))),
            None => true,
        };
        Ok(())
    }

    async fn login(&mut self, config: &Config) -> Result<()> {
        let mechanism = match config.mechanism {
            Some(m) => m,
            None if config.user.is_empty() => return Ok(()),
            None if self.sha256 => Mechanism::ScramSha256,
            None => Mechanism::ScramSha1,
        };
        let db = config.auth_db();
        match mechanism {
            Mechanism::ScramSha256 => {
                let password = saslprep::prepare(&config.password);
                self.scram(Hash::Sha256, "SCRAM-SHA-256", db, &config.user, password.as_bytes()).await
            }
            Mechanism::ScramSha1 => {
                let password = auth::mongo_sha1_password(&config.user, &config.password);
                self.scram(Hash::Sha1, "SCRAM-SHA-1", db, &config.user, password.as_bytes()).await
            }
            Mechanism::Plain => {
                let mut payload = Vec::with_capacity(config.user.len() + config.password.len() + 2);
                payload.push(0);
                payload.extend_from_slice(config.user.as_bytes());
                payload.push(0);
                payload.extend_from_slice(config.password.as_bytes());
                self.check()?;
                let start = self.command(db, Concern::None, |w| {
                    w.int32("saslStart", 1);
                    w.string("mechanism", "PLAIN");
                    w.binary("payload", 0, &payload);
                    w.int32("autoAuthorize", 1);
                })?;
                self.exchange(start).await?;
                match self.reply().get::<Option<bool>>("done")? {
                    Some(true) => Ok(()),
                    _ => Err(Error::Auth("PLAIN: the server wants more than the password")),
                }
            }
            Mechanism::Gssapi => self.gssapi(config).await,
            Mechanism::X509 => {
                self.check()?;
                let start = self.command("$external", Concern::None, |w| {
                    w.int32("authenticate", 1);
                    w.string("mechanism", "MONGODB-X509");
                    if !config.user.is_empty() {
                        w.string("user", &config.user);
                    }
                })?;
                self.exchange(start).await
            }
        }
    }

    /// A Kerberos login (SASL GSSAPI) with the ticket in the credential
    /// cache for `SERVICE_NAME/host`.
    #[cfg(feature = "gssapi")]
    async fn gssapi(&mut self, config: &Config) -> Result<()> {
        use dbio_core::gss;
        let k = &config.kerberos;
        let host = if k.service_host.is_empty() { self.host.as_str() } else { k.service_host.as_str() };
        let realm = (!k.service_realm.is_empty()).then_some(k.service_realm.as_str());
        let target = gss::principal(&k.service_name, host, realm);
        let user = (!config.user.is_empty()).then_some(config.user.as_str());
        let kerr = |e: gss::Error| Error::Kerberos(e.0.into());
        let (mut ctx, mut payload) = gss::Client::new(&target, user, gss::Options::default()).map_err(kerr)?;
        self.check()?;
        let start = self.command("$external", Concern::None, |w| {
            w.int32("saslStart", 1);
            w.string("mechanism", "GSSAPI");
            w.binary("payload", 0, &payload);
            w.int32("autoAuthorize", 1);
        })?;
        self.exchange(start).await?;
        let conversation = self.reply().get::<i32>("conversationId")?;
        // The context's tokens, then the security layer: a server that
        // never finishes cannot keep the login going.
        for _ in 0..10 {
            let d = self.reply();
            if d.get::<Option<bool>>("done")?.unwrap_or(false) {
                return if ctx.is_complete() {
                    Ok(())
                } else {
                    Err(Error::Auth("GSSAPI: the server was done before the context was"))
                };
            }
            let theirs = d.get::<&[u8]>("payload")?;
            payload = if ctx.is_complete() {
                ctx.sasl_layer(theirs, &config.user).map_err(kerr)?
            } else {
                ctx.step(theirs).map_err(kerr)?
            };
            self.check()?;
            let start = self.command("$external", Concern::None, |w| {
                w.int32("saslContinue", 1);
                w.int32("conversationId", conversation);
                w.binary("payload", 0, &payload);
            })?;
            self.exchange(start).await?;
        }
        Err(Error::Auth("GSSAPI: the server never finished the conversation"))
    }

    #[cfg(not(feature = "gssapi"))]
    async fn gssapi(&mut self, _config: &Config) -> Result<()> {
        Err(Error::Unsupported("authMechanism=GSSAPI needs the gssapi feature"))
    }

    async fn scram(&mut self, hash: Hash, name: &str, db: &str, user: &str, password: &[u8]) -> Result<()> {
        let (mut scram, first) = Scram::start(hash, user)?;
        self.check()?;
        let start = self.command(db, Concern::None, |w| {
            w.int32("saslStart", 1);
            w.string("mechanism", name);
            w.binary("payload", 0, first.as_bytes());
            w.int32("autoAuthorize", 1);
            let o = w.open_document("options");
            w.boolean("skipEmptyExchange", true);
            w.close(o);
        })?;
        self.exchange(start).await?;
        let d = self.reply();
        let conversation = d.get::<i32>("conversationId")?;
        let fin = scram.finish(password, d.get::<&[u8]>("payload")?)?;
        let mut done = false;
        let mut verified = false;
        let mut payload = fin.into_bytes();
        // The final message, then empty ones until the server is done: a
        // server that never is cannot keep the login going.
        for _ in 0..5 {
            self.check()?;
            let start = self.command(db, Concern::None, |w| {
                w.int32("saslContinue", 1);
                w.int32("conversationId", conversation);
                w.binary("payload", 0, &payload);
            })?;
            self.exchange(start).await?;
            let d = self.reply();
            if !verified {
                scram.verify(d.get::<&[u8]>("payload")?)?;
                verified = true;
            }
            if d.get::<Option<bool>>("done")?.unwrap_or(false) {
                done = true;
                break;
            }
            payload.clear();
        }
        if !done {
            return Err(Error::Auth("SCRAM: the server never finished the conversation"));
        }
        Ok(())
    }

    // ---- state ------------------------------------------------------------------

    /// Marks the connection unusable after an error that leaves it in an
    /// unknown state.
    #[cold]
    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.close_now();
        }
        e
    }

    /// Fails on a closed connection.
    #[inline]
    pub(crate) fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.broken = true;
        }
        if self.broken {
            return Err(Error::Closed);
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        if self.is_closed() || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.close_now();
        }
        !self.broken
    }

    /// Ends the connection without waiting: the server ends the session
    /// and its cursors when the socket closes.
    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.io.shutdown();
    }

    // ---- requests and replies -----------------------------------------------------

    fn next_req(&mut self) -> i32 {
        self.req = self.req.wrapping_add(1) & i32::MAX;
        self.req
    }

    /// Starts a request: the kill of a dropped cursor first, if one is
    /// owed, then the message's header. Returns where the message starts.
    #[inline]
    fn begin(&mut self) -> usize {
        self.io.wbuf.clear();
        if self.io.wbuf.capacity() > BUF_KEEP {
            self.io.wbuf.shrink_to(4096);
        }
        self.kill_req = 0;
        self.abort_req = 0;
        self.retry_armed = false;
        if self.kill_id != 0 {
            self.write_kill();
        }
        if self.owed_abort != 0 {
            self.write_abort();
        }
        let req = self.next_req();
        header(&mut self.io.wbuf, req, 0)
    }

    /// Writes the abort of a transaction dropped before its end, ahead of
    /// the request.
    #[cold]
    fn write_abort(&mut self) {
        let req = self.next_req();
        self.abort_req = req;
        let start = header(&mut self.io.wbuf, req, 0);
        let mut w = Writer::new(&mut self.io.wbuf);
        let at = w.begin();
        w.int32("abortTransaction", 1);
        write_lsid(&mut w, &self.lsid);
        w.int64("txnNumber", self.owed_abort);
        w.boolean("autocommit", false);
        w.string("$db", "admin");
        w.end(at);
        let len = (self.io.wbuf.len() - start) as u32;
        if let Some(l) = self.io.wbuf.get_mut(start..start + 4) {
            l.copy_from_slice(&len.to_le_bytes());
        }
    }

    #[cold]
    fn write_kill(&mut self) {
        let req = self.next_req();
        self.kill_req = req;
        let start = header(&mut self.io.wbuf, req, 0);
        let (db, coll) = self.kill_ns.split_once('.').unwrap_or((&self.kill_ns, ""));
        let mut w = Writer::new(&mut self.io.wbuf);
        let at = w.begin();
        w.string("killCursors", coll);
        let a = w.open_array("cursors");
        w.int64("0", self.kill_id);
        w.close(a);
        w.string("$db", db);
        w.end(at);
        let len = (self.io.wbuf.len() - start) as u32;
        if let Some(l) = self.io.wbuf.get_mut(start..start + 4) {
            l.copy_from_slice(&len.to_le_bytes());
        }
    }

    /// Starts a request and writes its command document: what `f` writes,
    /// the configured concern, and `$db`.
    #[inline]
    pub(crate) fn command(&mut self, db: &str, concern: Concern, f: impl FnOnce(&mut Writer<'_>)) -> Result<usize> {
        let start = self.begin();
        let mut w = Writer::new(&mut self.io.wbuf);
        let at = w.begin();
        f(&mut w);
        match self.txn {
            Txn::Starting | Txn::Active => {
                // A command of the transaction: its session and number;
                // the first starts it, with its read concern.
                write_lsid(&mut w, &self.lsid);
                w.int64("txnNumber", self.txn_number);
                if self.txn == Txn::Starting {
                    w.boolean("startTransaction", true);
                    if !self.txn_rc.is_empty() {
                        let r = w.open_document("readConcern");
                        w.string("level", &self.txn_rc);
                        w.close(r);
                    } else if let Some(rc) = &self.rc {
                        w.document("readConcern", rc);
                    }
                }
                w.boolean("autocommit", false);
            }
            Txn::None => {
                match (concern, &self.rc, &self.wc) {
                    (Concern::Read, Some(rc), _) => w.document("readConcern", rc),
                    (Concern::Write | Concern::RetryWrite, _, Some(wc)) => w.document("writeConcern", wc),
                    _ => {}
                }
                if concern == Concern::RetryWrite && self.retry_writes {
                    self.txn_number += 1;
                    self.retry_armed = true;
                    write_lsid(&mut w, &self.lsid);
                    w.int64("txnNumber", self.txn_number);
                }
                if concern == Concern::Read {
                    if let Some(rp) = &self.rp {
                        w.document("$readPreference", rp);
                    }
                }
            }
        }
        w.string("$db", db);
        w.end(at);
        w.result()?;
        if self.txn == Txn::Starting {
            self.txn = Txn::Active;
        }
        Ok(start)
    }

    /// Opens a document sequence section named `ident`.
    #[inline]
    fn seq(&mut self, ident: &str) -> usize {
        self.io.wbuf.push(1);
        let at = self.io.wbuf.len();
        self.io.wbuf.extend_from_slice(&[0; 4]);
        self.io.wbuf.extend_from_slice(ident.as_bytes());
        self.io.wbuf.push(0);
        at
    }

    #[inline]
    fn end_seq(&mut self, at: usize) {
        let n = (self.io.wbuf.len() - at) as u32;
        if let Some(l) = self.io.wbuf.get_mut(at..at + 4) {
            l.copy_from_slice(&n.to_le_bytes());
        }
    }

    /// Writes `d` as a document of the open sequence.
    #[inline]
    fn seq_doc<D: Document + ?Sized>(&mut self, d: &D) -> Result<()> {
        let mark = self.io.wbuf.len();
        let mut w = Writer::new(&mut self.io.wbuf);
        let at = w.begin();
        d.write_fields(&mut w);
        w.end(at);
        w.result()?;
        if self.io.wbuf.len() - mark > self.server.max_bson_object_size {
            return Err(Error::Usage("a document larger than the server's maxBsonObjectSize"));
        }
        Ok(())
    }

    /// Sends the request whose message starts at `start`, and reads its
    /// reply; a reply that says the command failed is an error.
    #[inline]
    pub(crate) async fn exchange(&mut self, start: usize) -> Result<()> {
        let len = self.io.wbuf.len() - start;
        if len > self.server.max_message_size.max(1 << 20) {
            return Err(Error::Usage("a message larger than the server's maxMessageSizeBytes"));
        }
        if let Some(l) = self.io.wbuf.get_mut(start..start + 4) {
            l.copy_from_slice(&(len as u32).to_le_bytes());
        }
        let req = self.req;
        if let Err(e) = self.io.send().await {
            return Err(self.fatal(e));
        }
        if self.kill_req != 0 {
            self.kill_id = 0;
            let k = std::mem::take(&mut self.kill_req);
            // The kill's own failure, such as a cursor that timed out
            // already, is of no interest.
            if let Err(e) = self.read_reply(k).await {
                return Err(self.fatal(e));
            }
        }
        if self.abort_req != 0 {
            self.owed_abort = 0;
            let k = std::mem::take(&mut self.abort_req);
            // Nor the abort's: the server ends the transaction anyway.
            if let Err(e) = self.read_reply(k).await {
                return Err(self.fatal(e));
            }
        }
        if let Err(e) = self.read_reply(req).await {
            return Err(self.fatal(e));
        }
        match command_error(doc_at(&self.io.buf, self.body)) {
            None => Ok(()),
            Some(e) => Err(e),
        }
    }

    /// [`exchange`](Self::exchange), and once more on a new connection if
    /// it fails in a way that `retry` allows to.
    #[inline]
    pub(crate) async fn exchange_retry(&mut self, start: usize, retry: Retry) -> Result<()> {
        let e = match self.exchange(start).await {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        let again = match retry {
            Retry::No => false,
            Retry::Read => {
                self.txn == Txn::None
                    && self.config.as_ref().is_some_and(|c| c.retry_reads)
                    && (e.is_retryable() || matches!(e, Error::Closed))
            }
            Retry::Write => self.retry_armed && retryable_write(&e, self.server.max_wire_version),
        };
        if !again {
            return Err(e);
        }
        // Out of line, so the common path's future stays small.
        Box::pin(self.retry(start, e)).await
    }

    /// Sends the request at `start` again on a new connection to the server
    /// found now; the request is still in the write buffer as it was sent.
    #[cold]
    async fn retry(&mut self, start: usize, first: Error) -> Result<()> {
        let mut msg = std::mem::take(&mut self.io.wbuf);
        if start >= msg.len() {
            return Err(first);
        }
        msg.drain(..start);
        if self.reconnect().await.is_err() {
            return Err(first);
        }
        let req = self.next_req();
        if let Some(h) = msg.get_mut(4..8) {
            h.copy_from_slice(&req.to_le_bytes());
        }
        self.io.wbuf = msg;
        match self.exchange(0).await {
            // Nothing of the write was done the second time: what the first
            // try did is the answer.
            Err(e) if e.labels().has(Labels::NO_WRITES_PERFORMED) => Err(first),
            r => r,
        }
    }

    // ---- transactions ---------------------------------------------------------

    /// Starts a transaction: nothing is sent until its first command.
    pub(crate) fn start_txn(&mut self, opts: &TransactionOptions<'_>) -> Result<()> {
        self.check()?;
        if !self.sessions || (self.server.set_name.is_empty() && !self.server.is_mongos) {
            return Err(Error::Unsupported("transactions need a replica set or a sharded cluster"));
        }
        if self.txn != Txn::None {
            return Err(Error::Usage("a transaction is already open on this connection"));
        }
        self.txn_rc.clear();
        if let Some(l) = opts.read_concern {
            self.txn_rc.push_str(l);
        }
        self.txn_wc.clear();
        if opts.write_concern.is_some() || opts.journal.is_some() || opts.w_timeout.is_some() {
            let mut w = Writer::new(&mut self.txn_wc);
            let at = w.begin();
            match opts.write_concern {
                Some(W::Nodes(n)) => w.int32("w", (*n).min(i32::MAX as u32) as i32),
                Some(W::Majority) => w.string("w", "majority"),
                Some(W::Tag(t)) => w.string("w", t),
                None => {}
            }
            if let Some(j) = opts.journal {
                w.boolean("j", j);
            }
            if let Some(t) = opts.w_timeout {
                w.int64("wtimeout", t.as_millis().min(i64::MAX as u128) as i64);
            }
            w.end(at);
            w.result()?;
        }
        self.txn_number += 1;
        self.txn = Txn::Starting;
        Ok(())
    }

    /// Writes `commitTransaction` or `abortTransaction`; with `majority`,
    /// the write concern of a commit sent again.
    fn write_end(&mut self, name: &str, majority: bool) -> Result<usize> {
        let start = self.begin();
        let mut w = Writer::new(&mut self.io.wbuf);
        let at = w.begin();
        w.int32(name, 1);
        write_lsid(&mut w, &self.lsid);
        w.int64("txnNumber", self.txn_number);
        w.boolean("autocommit", false);
        if majority {
            let c = w.open_document("writeConcern");
            w.string("w", "majority");
            w.int64("wtimeout", 10_000);
            w.close(c);
        } else if !self.txn_wc.is_empty() {
            if let Ok(d) = Doc::from_bytes(&self.txn_wc) {
                w.document("writeConcern", &d);
            }
        } else if let Some(wc) = &self.wc {
            w.document("writeConcern", wc);
        }
        w.string("$db", "admin");
        w.end(at);
        w.result()?;
        Ok(start)
    }

    /// Commits the transaction; one that ran nothing has nothing to commit.
    /// A commit that fails on the network or as the primary steps down is
    /// sent once more, on a new connection, as the server allows.
    pub(crate) async fn commit_txn(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.txn, Txn::None) {
            Txn::None => return Err(Error::Usage("no transaction is open")),
            Txn::Starting => return Ok(()),
            Txn::Active => {}
        }
        self.check()?;
        let start = self.write_end("commitTransaction", false)?;
        match self.exchange(start).await {
            Err(e)
                if self.config.is_some() && (retryable_write(&e, self.server.max_wire_version) || e.is_retryable()) =>
            {
                Box::pin(self.commit_again(e)).await
            }
            r => r,
        }
    }

    #[cold]
    async fn commit_again(&mut self, first: Error) -> Result<()> {
        if (self.is_closed() || first.is_retryable()) && self.reconnect().await.is_err() {
            return Err(first);
        }
        let start = self.write_end("commitTransaction", true)?;
        self.exchange(start).await
    }

    /// Aborts the transaction. The server's answer is of no interest: a
    /// transaction it no longer has is over too.
    pub(crate) async fn abort_txn(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.txn, Txn::None) {
            Txn::None => return Err(Error::Usage("no transaction is open")),
            Txn::Starting => return Ok(()),
            Txn::Active => {}
        }
        if self.check().is_err() {
            return Ok(());
        }
        let start = self.write_end("abortTransaction", false)?;
        match self.exchange(start).await {
            Err(e) if e.is_fatal() => Err(e),
            _ => Ok(()),
        }
    }

    /// What dropping a transaction before its end does without waiting: it
    /// is aborted with the connection's next request.
    pub(crate) fn drop_txn(&mut self) {
        if std::mem::replace(&mut self.txn, Txn::None) == Txn::Active && !self.is_closed() {
            self.owed_abort = self.txn_number;
        }
    }

    /// Reads the reply to request `req` and finds its body.
    async fn read_reply(&mut self, req: i32) -> Result<()> {
        let len = self.io.read_msg().await?;
        let b = self.io.buf.get(..len).unwrap_or_default();
        let field = |p: usize| b.get(p..p + 4).and_then(|s| s.try_into().ok()).map(i32::from_le_bytes).unwrap_or(0);
        if field(8) != req {
            return Err(Error::Protocol("a reply to another request"));
        }
        match field(12) {
            OP_MSG => {}
            OP_COMPRESSED => return Err(Error::Protocol("a compressed reply, though no compression was agreed")),
            _ => return Err(Error::Protocol("a reply that is not an OP_MSG")),
        }
        let flags = field(16) as u32;
        if flags & 0xFFFF & !(FLAG_CHECKSUM | FLAG_MORE_TO_COME) != 0 {
            return Err(Error::Protocol("a reply with flags this driver does not know"));
        }
        if flags & FLAG_MORE_TO_COME != 0 {
            return Err(Error::Protocol("a streamed reply, which was not asked for"));
        }
        let end = if flags & FLAG_CHECKSUM != 0 { len.saturating_sub(4) } else { len };
        let mut p = HEADER + 4;
        let mut body = None;
        while p < end {
            let kind = b.get(p).copied().unwrap_or(0xFF);
            let size = field(p + 1);
            if size < 4 || (size as usize) > end - p - 1 {
                return Err(Error::Protocol("a section whose length is out of bounds"));
            }
            let size = size as usize;
            match kind {
                0 if body.is_none() => {
                    let range = (p + 1, p + 1 + size);
                    if Doc::from_bytes(b.get(range.0..range.1).unwrap_or_default()).is_err() {
                        return Err(Error::Protocol("a reply body that is not a document"));
                    }
                    body = Some(range);
                }
                1 => {}
                _ => return Err(Error::Protocol("a section of an unknown kind, or a second body")),
            }
            p += 1 + size;
        }
        self.body = body.ok_or_else(|| Error::Protocol("a reply with no body"))?;
        Ok(())
    }

    /// The last reply's body.
    #[inline]
    pub(crate) fn reply(&self) -> Doc<'_> {
        doc_at(&self.io.buf, self.body)
    }

    /// Reads the cursor of the reply: its id and where its batch lies in the
    /// buffer, keeping its namespace for getMore when `keep_ns`.
    #[inline]
    fn cursor_reply(&mut self, first: bool, keep_ns: bool) -> Result<(i64, (usize, usize))> {
        let d = doc_at(&self.io.buf, self.body);
        let c: Doc = d.get("cursor")?;
        let id: i64 = c.get("id")?;
        let batch: Array = c.get(if first { "firstBatch" } else { "nextBatch" })?;
        if keep_ns && id != 0 {
            let ns: &str = c.get("ns")?;
            self.cur_ns.clear();
            self.cur_ns.push_str(ns);
        }
        Ok((id, offset(&self.io.buf, batch.as_doc().as_bytes())))
    }

    /// The result of a write command: documents written, modified and
    /// upserted; a write error is an error.
    fn write_result(&self, base: usize, before: u64) -> Result<UpdateResult> {
        let d = self.reply();
        let n = d.get::<Option<u64>>("n")?.unwrap_or(0);
        let modified = d.get::<Option<u64>>("nModified")?.unwrap_or(0);
        let upserted = d.get::<Option<Array>>("upserted")?.map_or(0, |a| a.len() as u64);
        if let Some(errors) = d.get::<Option<Array>>("writeErrors")? {
            if let Some(e) = errors.docs().next() {
                let e = e?;
                return Err(Error::Write(Box::new(WriteError {
                    index: base + e.get::<Option<usize>>("index")?.unwrap_or(0),
                    code: e.get::<Option<i32>>("code")?.unwrap_or(0),
                    message: e.get::<Option<&str>>("errmsg")?.unwrap_or("").into(),
                    n: before + n,
                    write_concern: false,
                    labels: labels_of(d),
                })));
            }
        }
        if let Some(e) = d.get::<Option<Doc>>("writeConcernError")? {
            return Err(Error::Write(Box::new(WriteError {
                index: 0,
                code: e.get::<Option<i32>>("code")?.unwrap_or(0),
                message: e.get::<Option<&str>>("errmsg")?.unwrap_or("").into(),
                n: before + n,
                write_concern: true,
                labels: labels_of(d),
            })));
        }
        Ok(UpdateResult { matched: n, modified, upserted })
    }

    // ---- what the public API runs ---------------------------------------------------

    pub(crate) async fn run_command<D: Document + ?Sized>(&mut self, db: &str, cmd: &D) -> Result<Doc<'_>> {
        self.check()?;
        let start = self.command(db, Concern::None, |w| cmd.write_fields(w))?;
        self.exchange(start).await?;
        Ok(self.reply())
    }

    pub(crate) async fn run_cursor<D: Document + ?Sized>(&mut self, db: &str, cmd: &D) -> Result<RawCursor<'_, S>> {
        self.check()?;
        let start = self.command(db, Concern::None, |w| cmd.write_fields(w))?;
        self.exchange(start).await?;
        let (id, batch) = self.cursor_reply(true, true)?;
        Ok(RawCursor::new(self, id, batch, 0))
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.check()?;
        let start = self.command("admin", Concern::None, |w| w.int32("ping", 1))?;
        self.exchange(start).await
    }

    #[inline]
    fn write_find<F: Document + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        filter: &F,
        o: &FindOptions<'_>,
        single: bool,
    ) -> Result<usize> {
        self.command(db, Concern::Read, |w| {
            w.string("find", coll);
            w.document("filter", filter);
            if let Some(p) = o.projection {
                w.document("projection", p);
            }
            if let Some(s) = o.sort {
                w.document("sort", s);
            }
            if let Some(h) = o.hint {
                w.document("hint", h);
            }
            if let Some(c) = o.collation {
                w.document("collation", c);
            }
            if o.skip > 0 {
                let n = signed(o.skip, w);
                w.int64("skip", n);
            }
            if single {
                w.int64("limit", 1);
                w.boolean("singleBatch", true);
            } else {
                if o.limit > 0 {
                    let n = signed(o.limit, w);
                    w.int64("limit", n);
                }
                if o.batch_size > 0 {
                    w.int32("batchSize", o.batch_size.min(i32::MAX as u32) as i32);
                }
            }
            if let Some(t) = o.max_time {
                w.int64("maxTimeMS", t.as_millis().min(i64::MAX as u128) as i64);
            }
            if o.allow_disk_use {
                w.boolean("allowDiskUse", true);
            }
        })
    }

    pub(crate) async fn find<F: Document + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        filter: &F,
        o: &FindOptions<'_>,
    ) -> Result<RawCursor<'_, S>> {
        self.check()?;
        let start = self.write_find(db, coll, filter, o, false)?;
        self.exchange_retry(start, Retry::Read).await?;
        let (id, batch) = self.cursor_reply(true, true)?;
        Ok(RawCursor::new(self, id, batch, o.batch_size))
    }

    pub(crate) async fn find_one<F: Document + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        filter: &F,
        o: &FindOptions<'_>,
    ) -> Result<Option<Doc<'_>>> {
        self.check()?;
        let start = self.write_find(db, coll, filter, o, true)?;
        self.exchange_retry(start, Retry::Read).await?;
        let (_, (s, e)) = self.cursor_reply(true, false)?;
        let batch = Array::from_bytes(self.io.buf.get(s..e).unwrap_or_default())?;
        batch.docs().next().transpose()
    }

    async fn get_more(&mut self, id: i64, batch_size: u32) -> Result<(i64, (usize, usize))> {
        self.check()?;
        let ns = std::mem::take(&mut self.cur_ns);
        let (db, coll) = ns.split_once('.').unwrap_or((&ns, ""));
        let start = self.command(db, Concern::None, |w| {
            w.int64("getMore", id);
            w.string("collection", coll);
            if batch_size > 0 {
                w.int32("batchSize", batch_size.min(i32::MAX as u32) as i32);
            }
        });
        self.cur_ns = ns;
        let start = start?;
        self.exchange(start).await?;
        self.cursor_reply(false, false)
    }

    pub(crate) async fn insert_one<D: Document + ?Sized>(&mut self, db: &str, coll: &str, doc: &D) -> Result<()> {
        self.check()?;
        let start = self.command(db, Concern::RetryWrite, |w| {
            w.string("insert", coll);
            w.boolean("ordered", true);
        })?;
        let sec = self.seq("documents");
        self.seq_doc(doc)?;
        self.end_seq(sec);
        self.exchange_retry(start, Retry::Write).await?;
        self.write_result(0, 0).map(|_| ())
    }

    pub(crate) async fn insert_many<I>(&mut self, db: &str, coll: &str, docs: I, ordered: bool) -> Result<u64>
    where
        I: IntoIterator,
        I::Item: Document,
    {
        self.check()?;
        let mut it = docs.into_iter();
        let mut carry = None;
        let (mut total, mut index) = (0u64, 0usize);
        let mut failed: Option<Error> = None;
        let max_msg = self.server.max_message_size;
        let max_batch = self.server.max_write_batch_size.max(1);
        loop {
            let Some(first) = carry.take().or_else(|| it.next()) else { break };
            let start = self.command(db, Concern::RetryWrite, |w| {
                w.string("insert", coll);
                w.boolean("ordered", ordered);
            })?;
            let sec = self.seq("documents");
            self.seq_doc(&first)?;
            let mut count = 1;
            for d in it.by_ref() {
                let mark = self.io.wbuf.len();
                self.seq_doc(&d)?;
                if self.io.wbuf.len() - start > max_msg || count == max_batch {
                    // The message is full: this one starts the next.
                    self.io.wbuf.truncate(mark);
                    carry = Some(d);
                    break;
                }
                count += 1;
            }
            self.end_seq(sec);
            self.exchange_retry(start, Retry::Write).await?;
            match self.write_result(index, total) {
                Ok(r) => total += r.matched,
                Err(Error::Write(e)) => {
                    total = e.n;
                    if ordered || e.write_concern {
                        return Err(Error::Write(e));
                    }
                    failed.get_or_insert(Error::Write(e));
                }
                Err(e) => return Err(e),
            }
            index += count;
        }
        match failed {
            Some(Error::Write(mut e)) => {
                e.n = total;
                Err(Error::Write(e))
            }
            Some(e) => Err(e),
            None => Ok(total),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn update<F, U>(
        &mut self,
        db: &str,
        coll: &str,
        filter: &F,
        update: &U,
        multi: bool,
        o: &UpdateOptions<'_>,
    ) -> Result<UpdateResult>
    where
        F: Document + ?Sized,
        U: ToBson + ?Sized,
    {
        self.check()?;
        // An update of many documents is no retryable write.
        let concern = if multi { Concern::Write } else { Concern::RetryWrite };
        let start = self.command(db, concern, |w| {
            w.string("update", coll);
            w.boolean("ordered", true);
        })?;
        let sec = self.seq("updates");
        let mut w = Writer::new(&mut self.io.wbuf);
        let at = w.begin();
        w.document("q", filter);
        update.write_bson("u", &mut w);
        if multi {
            w.boolean("multi", true);
        }
        if o.upsert {
            w.boolean("upsert", true);
        }
        if let Some(a) = o.array_filters {
            a.write_bson("arrayFilters", &mut w);
        }
        if let Some(h) = o.hint {
            w.document("hint", h);
        }
        if let Some(c) = o.collation {
            w.document("collation", c);
        }
        w.end(at);
        w.result()?;
        self.end_seq(sec);
        self.exchange_retry(start, Retry::Write).await?;
        self.write_result(0, 0)
    }

    pub(crate) async fn delete<F: Document + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        filter: &F,
        many: bool,
    ) -> Result<u64> {
        self.check()?;
        let concern = if many { Concern::Write } else { Concern::RetryWrite };
        let start = self.command(db, concern, |w| {
            w.string("delete", coll);
            w.boolean("ordered", true);
        })?;
        let sec = self.seq("deletes");
        let mut w = Writer::new(&mut self.io.wbuf);
        let at = w.begin();
        w.document("q", filter);
        w.int32("limit", if many { 0 } else { 1 });
        w.end(at);
        w.result()?;
        self.end_seq(sec);
        self.exchange_retry(start, Retry::Write).await?;
        self.write_result(0, 0).map(|r| r.matched)
    }

    pub(crate) async fn find_and_modify<F, U>(
        &mut self,
        db: &str,
        coll: &str,
        filter: &F,
        update: Option<&U>,
        return_new: bool,
        upsert: bool,
    ) -> Result<Option<Doc<'_>>>
    where
        F: Document + ?Sized,
        U: ToBson + ?Sized,
    {
        self.check()?;
        let start = self.command(db, Concern::RetryWrite, |w| {
            w.string("findAndModify", coll);
            w.document("query", filter);
            match update {
                Some(u) => {
                    u.write_bson("update", w);
                    if return_new {
                        w.boolean("new", true);
                    }
                    if upsert {
                        w.boolean("upsert", true);
                    }
                }
                None => w.boolean("remove", true),
            }
        })?;
        self.exchange_retry(start, Retry::Write).await?;
        let d = self.reply();
        if let Some(e) = d.get::<Option<Doc>>("writeConcernError")? {
            return Err(Error::Write(Box::new(WriteError {
                index: 0,
                code: e.get::<Option<i32>>("code")?.unwrap_or(0),
                message: e.get::<Option<&str>>("errmsg")?.unwrap_or("").into(),
                n: 0,
                write_concern: true,
                labels: labels_of(d),
            })));
        }
        d.get::<Option<Doc>>("value")
    }

    pub(crate) async fn count<F: Document + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        filter: Option<&F>,
    ) -> Result<u64> {
        self.check()?;
        if let Some(filter) = filter {
            // Counted by an aggregation, as the specification's
            // countDocuments: the `count` command answers an empty filter
            // from the collection's metadata, which counts documents of
            // transactions not committed, and has no place in a
            // transaction.
            let start = self.command(db, Concern::Read, |w| {
                w.string("aggregate", coll);
                let p = w.open_array("pipeline");
                let m = w.open_document("0");
                w.document("$match", filter);
                w.close(m);
                let g = w.open_document("1");
                let gd = w.open_document("$group");
                w.int32("_id", 1);
                let n = w.open_document("n");
                w.int32("$sum", 1);
                w.close(n);
                w.close(gd);
                w.close(g);
                w.close(p);
                let c = w.open_document("cursor");
                w.close(c);
            })?;
            self.exchange_retry(start, Retry::Read).await?;
            let (_, (s, e)) = self.cursor_reply(true, false)?;
            let batch = Array::from_bytes(self.io.buf.get(s..e).unwrap_or_default())?;
            return match batch.docs().next().transpose()? {
                Some(d) => d.get("n"),
                None => Ok(0),
            };
        }
        let start = self.command(db, Concern::Read, |w| w.string("count", coll))?;
        self.exchange_retry(start, Retry::Read).await?;
        self.reply().get("n")
    }

    pub(crate) async fn distinct<F: Document + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        field: &str,
        filter: &F,
    ) -> Result<Array<'_>> {
        self.check()?;
        let start = self.command(db, Concern::Read, |w| {
            w.string("distinct", coll);
            w.string("key", field);
            w.document("query", filter);
        })?;
        self.exchange_retry(start, Retry::Read).await?;
        self.reply().get("values")
    }

    pub(crate) async fn aggregate<P: ToBson + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        pipeline: &P,
        batch_size: u32,
    ) -> Result<RawCursor<'_, S>> {
        self.check()?;
        let start = self.command(db, Concern::Read, |w| {
            w.string("aggregate", coll);
            pipeline.write_bson("pipeline", w);
            let c = w.open_document("cursor");
            if batch_size > 0 {
                w.int32("batchSize", batch_size.min(i32::MAX as u32) as i32);
            }
            w.close(c);
        })?;
        // A pipeline that writes, with $out or $merge, is not read again.
        let writes = {
            let b = self.io.wbuf.get(start..).unwrap_or_default();
            b.windows(6).any(|x| x == b"$merge") || b.windows(5).any(|x| x == b"$out\0")
        };
        self.exchange_retry(start, if writes { Retry::No } else { Retry::Read }).await?;
        let (id, batch) = self.cursor_reply(true, true)?;
        Ok(RawCursor::new(self, id, batch, batch_size))
    }

    pub(crate) async fn create_index<K: Document + ?Sized>(
        &mut self,
        db: &str,
        coll: &str,
        name: &str,
        keys: &K,
        unique: bool,
    ) -> Result<()> {
        self.check()?;
        let start = self.command(db, Concern::Write, |w| {
            w.string("createIndexes", coll);
            let a = w.open_array("indexes");
            let i = w.open_document("0");
            w.document("key", keys);
            w.string("name", name);
            if unique {
                w.boolean("unique", true);
            }
            w.close(i);
            w.close(a);
        })?;
        self.exchange(start).await
    }

    pub(crate) async fn drop_collection(&mut self, db: &str, coll: &str) -> Result<()> {
        self.check()?;
        let start = self.command(db, Concern::Write, |w| w.string("drop", coll))?;
        match self.exchange(start).await {
            Err(e) if e.code() == Some(code::NAMESPACE_NOT_FOUND) => Ok(()),
            r => r,
        }
    }
}

/// The write concern of `config`, as the document commands carry.
fn write_concern(config: &Config) -> Result<Option<DocBuf>> {
    if !config.has_write_concern() {
        return Ok(None);
    }
    let mut buf = Vec::new();
    let mut w = Writer::new(&mut buf);
    let at = w.begin();
    match &config.w {
        Some(W::Nodes(n)) => w.int32("w", (*n).min(i32::MAX as u32) as i32),
        Some(W::Majority) => w.string("w", "majority"),
        Some(W::Tag(t)) => w.string("w", t),
        None => {}
    }
    if let Some(j) = config.journal {
        w.boolean("j", j);
    }
    if let Some(t) = config.w_timeout {
        w.int64("wtimeout", t.as_millis().min(i64::MAX as u128) as i64);
    }
    w.end(at);
    w.result()?;
    DocBuf::from_bytes(buf).map(Some)
}

/// A cursor being read: its batch lies in the connection's buffer, and
/// the next is fetched with getMore when it runs out.
pub(crate) struct RawCursor<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    id: i64,
    /// Where the batch's array lies in the buffer, and the next element.
    batch: (usize, usize),
    pos: usize,
    batch_size: u32,
}

impl<S> RawCursor<'_, S> {
    /// [`abandon`](Self::abandon), for a holder without the transport's
    /// bound.
    pub(crate) fn abandon_any(&mut self) {
        if self.id != 0 && !(self.core.broken || self.core.io.interrupted) {
            self.core.kill_id = self.id;
            std::mem::swap(&mut self.core.kill_ns, &mut self.core.cur_ns);
        }
        self.id = 0;
    }
}

impl<'c, S: Connect> RawCursor<'c, S> {
    fn new(core: &'c mut Core<S>, id: i64, batch: (usize, usize), batch_size: u32) -> Self {
        RawCursor { core, id, batch, pos: batch.0 + 4, batch_size }
    }

    /// Whether the batch in hand has another document.
    #[inline]
    pub(crate) fn ready(&self) -> bool {
        self.pos + 1 < self.batch.1
    }

    /// The next document of the batch in hand.
    #[inline]
    pub(crate) fn take(&mut self) -> Result<Doc<'_>> {
        let (s, end) = self.batch;
        let b = self.core.io.buf.get(s..end).unwrap_or_default();
        let mut it = DocIter::new(iter_at(b, self.pos - s));
        match it.next() {
            Some(Ok(d)) => {
                self.pos = s + it.pos();
                Ok(d)
            }
            Some(Err(e)) => {
                self.pos = end;
                Err(e)
            }
            None => {
                self.pos = end;
                Err(Error::Protocol("a cursor batch that ended early"))
            }
        }
    }

    /// The next document, fetching the next batch if the one in hand is
    /// done.
    pub(crate) async fn next(&mut self) -> Result<Option<Doc<'_>>> {
        while !self.ready() {
            if self.id == 0 {
                return Ok(None);
            }
            match self.core.get_more(self.id, self.batch_size).await {
                Ok((id, batch)) => {
                    self.id = id;
                    self.batch = batch;
                    self.pos = batch.0 + 4;
                }
                Err(e) => {
                    // The server's cursor is gone, or the connection.
                    self.id = 0;
                    self.batch = (0, 0);
                    self.pos = 0;
                    return Err(e);
                }
            }
        }
        self.take().map(Some)
    }

    /// The server's id of the cursor; 0 once it has sent its last batch.
    pub(crate) fn id(&self) -> i64 {
        self.id
    }

    /// What dropping the cursor before its end does without waiting: the
    /// server's cursor is killed with the connection's next request.
    pub(crate) fn abandon(&mut self) {
        if self.id != 0 && !self.core.is_closed() {
            self.core.kill_id = self.id;
            std::mem::swap(&mut self.core.kill_ns, &mut self.core.cur_ns);
        }
        self.id = 0;
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, host: &str, sock: S) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        Tls::VerifyCa => TlsMode::VerifyCa,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions {
        mode,
        root_cert: config.tls_ca.clone(),
        client_cert: config.tls_cert.clone(),
        client_key: config.tls_cert.clone(),
    };
    let name = if config.tls_server_name.is_empty() { host } else { &config.tls_server_name };
    sock.start_tls(&options, name).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}
