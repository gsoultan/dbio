//! The connection: the hello, the login, commands and their replies,
//! cursors and writes.
//!
//! Every command is one OP_MSG and its reply one OP_MSG, read whole into
//! the connection's buffer; documents are read from there in place. A
//! cursor dropped before its end is killed with the next request, in the
//! same write, so dropping one costs no round trip of its own.

use crate::auth::{self, Hash, Scram};
use crate::bson::{Array, Doc, DocBuf, DocIter, Document, ToBson, Writer, iter_at};
use crate::config::{Config, Mechanism, Tls, W};
use crate::error::{DbError, Error, Result, WriteError, code};
use crate::io::{HEADER, Io};
use crate::options::{FindOptions, ServerInfo, UpdateOptions, UpdateResult};
use dbio_core::connect::Connect;
use dbio_core::saslprep;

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
    /// resumes on a new connection.
    pub(crate) config: Option<std::sync::Arc<Config>>,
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
    Some(Error::Db(Box::new(DbError { code, code_name: code_name.into(), message: message.into() })))
}

impl<S: Connect> Core<S> {
    // ---- connecting -------------------------------------------------------------

    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut hosts = config.hosts.clone();
        let mut last = None;
        let mut i = 0;
        while let Some((host, port)) = hosts.get(i).cloned() {
            i += 1;
            let mut c = match Self::open(config, &host, port).await {
                Ok(c) => c,
                Err(e) => {
                    last = Some(e);
                    continue;
                }
            };
            let s = &c.server;
            if !config.replica_set.is_empty() && s.set_name != config.replica_set && !s.is_mongos {
                c.close_now();
                last = Some(Error::Config("a host that is not in the named replica set"));
                continue;
            }
            if !config.direct && !s.writable {
                // A secondary: follow its word on where the primary is.
                let primary = std::mem::take(&mut c.cur_ns);
                c.close_now();
                if let Some((h, p)) = primary.rsplit_once(':') {
                    if let Ok(p) = p.parse::<u16>() {
                        let h = h.trim_start_matches('[').trim_end_matches(']');
                        if !hosts.iter().any(|(a, b)| a == h && *b == p) {
                            hosts.push((h.into(), p));
                        }
                    }
                }
                last = Some(Error::Unsupported("no host is the writable primary"));
                continue;
            }
            if let Err(e) = c.login(config).await {
                c.close_now();
                return Err(e);
            }
            if let Err(e) = c.io.stream.set_timeout(config.io_timeout) {
                c.close_now();
                return Err(Error::Io(e));
            }
            c.cur_ns.clear();
            c.config = Some(std::sync::Arc::new(config.clone()));
            return Ok(c);
        }
        Err(last.unwrap_or(Error::Config("no hosts")))
    }

    /// Connects to one host and says hello.
    async fn open(config: &Config, host: &str, port: u16) -> Result<Self> {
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
        };
        if let Err(e) = c.hello(config).await {
            c.close_now();
            return Err(e);
        }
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
            })?;
            match self.exchange(start).await {
                Err(e) if !legacy && e.code() == Some(code::COMMAND_NOT_FOUND) => legacy = true,
                Err(e) => return Err(e),
                Ok(()) => break,
            }
        }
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
        // Where the primary is, kept for the host search.
        self.cur_ns.clear();
        self.cur_ns.push_str(d.get::<Option<&str>>("primary")?.unwrap_or(""));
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
        self.kill_req = 0;
        if self.kill_id != 0 {
            self.write_kill();
        }
        let req = self.next_req();
        header(&mut self.io.wbuf, req, 0)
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
        match (concern, &self.rc, &self.wc) {
            (Concern::Read, Some(rc), _) => w.document("readConcern", rc),
            (Concern::Write, _, Some(wc)) => w.document("writeConcern", wc),
            _ => {}
        }
        w.string("$db", db);
        w.end(at);
        w.result()?;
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
        if let Err(e) = self.read_reply(req).await {
            return Err(self.fatal(e));
        }
        match command_error(doc_at(&self.io.buf, self.body)) {
            None => Ok(()),
            Some(e) => Err(e),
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
        self.exchange(start).await?;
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
        self.exchange(start).await?;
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
        let start = self.command(db, Concern::Write, |w| {
            w.string("insert", coll);
            w.boolean("ordered", true);
        })?;
        let sec = self.seq("documents");
        self.seq_doc(doc)?;
        self.end_seq(sec);
        self.exchange(start).await?;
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
            let start = self.command(db, Concern::Write, |w| {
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
            self.exchange(start).await?;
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
        let start = self.command(db, Concern::Write, |w| {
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
        self.exchange(start).await?;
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
        let start = self.command(db, Concern::Write, |w| {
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
        self.exchange(start).await?;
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
        let start = self.command(db, Concern::Write, |w| {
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
        self.exchange(start).await?;
        let d = self.reply();
        if let Some(e) = d.get::<Option<Doc>>("writeConcernError")? {
            return Err(Error::Write(Box::new(WriteError {
                index: 0,
                code: e.get::<Option<i32>>("code")?.unwrap_or(0),
                message: e.get::<Option<&str>>("errmsg")?.unwrap_or("").into(),
                n: 0,
                write_concern: true,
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
        let start = self.command(db, Concern::Read, |w| {
            w.string("count", coll);
            if let Some(f) = filter {
                w.document("query", f);
            }
        })?;
        self.exchange(start).await?;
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
        self.exchange(start).await?;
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
        self.exchange(start).await?;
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
