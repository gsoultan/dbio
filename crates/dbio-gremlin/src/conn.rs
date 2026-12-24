//! The connection core: the WebSocket upgrade, requests and their replies,
//! written once over any transport.

use crate::bytecode::Bytecode;
use crate::config::{Config, Serializer, Tls, check_headers};
use crate::error::{Error, Result, ServerError, status};
use crate::graphbinary::{self, Bin, Envelope, uuid_bytes};
use crate::graphson::{Bindings, FromValue, Value, base64, decode, value_at};
use crate::graphson::{List, Map, Node};
use crate::io::{HEAD, Io, OP_BINARY, OP_CLOSE, OP_PING};
use crate::json::{Doc, Items, Parsed, Raw, check, write_int, write_str};
use dbio_core::connect::Connect;
use std::time::Instant;

/// The request format: GraphSON 3.0 (rewritten as GraphBinary after,
/// when the connection speaks it).
const MIME: &[u8] = b"application/vnd.gremlin-v3.0+json";
const WS_GUID: &[u8] = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
/// The most items traversers may stand for, in one request's results.
const MAX_BULK: u64 = 1 << 20;

/// A connection, its request and where its results stand.
pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    broken: bool,
    user: String,
    password: String,
    traversal_source: String,
    evaluation_timeout_ms: Option<u64>,
    /// The request's id, as text.
    id: [u8; 36],
    parsed: Parsed,
    /// Where the reply being served lies in the read buffer.
    msg: (usize, usize),
    /// Whether more replies to the request are to come (a 206 was the last).
    streaming: bool,
    /// The results of the reply being served: the items left of its list,
    /// or the one value when the data is not a list.
    cur: usize,
    end: usize,
    one: bool,
    /// A traverser's value still to stand this many more times.
    repeat: u64,
    repeat_at: usize,
    bulk: u64,
    /// The session the requests run in, and whether the server commits
    /// each of them.
    session: Option<[u8; 36]>,
    manage_transaction: bool,
    /// Whether a request has gone in the session, so the server has it.
    session_sent: bool,
    /// Whether requests and replies are GraphBinary; then `end` counts the
    /// items left of the reply's results.
    bin: bool,
    /// A GraphBinary request, as it is transcoded.
    tbuf: Vec<u8>,
    /// Room to work a GraphBinary reply's big numbers in.
    scratch: Vec<u8>,
}

/// A request: a script, a traversal's bytecode, the end of a transaction,
/// or the end of a session.
pub(crate) enum Req<'a, B: ?Sized> {
    Eval(&'a str, &'a B),
    Bytecode(&'a Bytecode),
    Tx(&'static str),
    Close,
}

impl<'a> Req<'a, ()> {
    pub(crate) fn traversal(b: &'a Bytecode) -> Self {
        Req::Bytecode(b)
    }
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn").field("closed", &self.broken).field("streaming", &self.streaming).finish_non_exhaustive()
    }
}

const BAD_REPLY: Error = Error::Protocol("a malformed reply");

/// A reply's status and where its results lie.
struct Reply {
    code: u16,
    cur: usize,
    end: usize,
    one: bool,
}

impl<S: Connect> Core<S> {
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        config.check()?;
        let deadline = config.connect_timeout.and_then(|d| Instant::now().checked_add(d));
        let mut stream = S::connect_tcp(&config.host, config.port, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        if config.tls != Tls::Off {
            stream = start_tls(config, stream).await?;
        }
        let mut c = Core {
            io: Io::new(stream, config.max_message),
            broken: false,
            user: config.user.clone(),
            password: config.password.clone(),
            traversal_source: config.traversal_source.clone(),
            evaluation_timeout_ms: config.evaluation_timeout.map(|d| d.as_millis().min(i64::MAX as u128) as u64),
            id: [b'0'; 36],
            parsed: Parsed::with_room(),
            msg: (0, 0),
            streaming: false,
            cur: 0,
            end: 0,
            one: false,
            repeat: 0,
            repeat_at: 0,
            bulk: 0,
            session: None,
            manage_transaction: false,
            session_sent: false,
            bin: config.serializer == Serializer::GraphBinary,
            tbuf: Vec::new(),
            scratch: Vec::new(),
        };
        c.io.deadline = deadline;
        let r = async {
            c.upgrade(config).await?;
            c.io.stream.set_timeout(config.io_timeout)?;
            c.io.deadline = None;
            Ok(())
        }
        .await;
        match r {
            Ok(()) => Ok(c),
            Err(e) => {
                c.close_now();
                Err(e)
            }
        }
    }

    /// The HTTP request that turns the connection into a WebSocket, and
    /// the check of its answer.
    async fn upgrade(&mut self, config: &Config) -> Result<()> {
        let mut nonce = [0u8; 16];
        nonce[..8].copy_from_slice(&self.io.rng.next().to_le_bytes());
        nonce[8..].copy_from_slice(&self.io.rng.next().to_le_bytes());
        let mut key = Vec::with_capacity(24);
        base64(&mut key, nonce.iter().copied());
        let host = if config.host.contains(':') {
            format!("[{}]:{}", config.host, config.port)
        } else {
            format!("{}:{}", config.host, config.port)
        };
        // Headers that sign the request, made for this connect.
        let mut signed = Vec::new();
        if let Some(aws) = &config.aws {
            let keys = match &aws.keys {
                Some(k) => k.clone(),
                None => crate::sigv4::Keys::from_env()
                    .ok_or(Error::Config("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are not set"))?,
            };
            signed = crate::sigv4::sign(aws, &keys, &host, &config.path, std::time::SystemTime::now());
        }
        if let Some(f) = &config.signer {
            signed.extend((f.0)(&host, &config.path));
        }
        check_headers(&signed)?;
        let mut req = std::mem::take(&mut self.io.wbuf);
        req.clear();
        req.extend_from_slice(b"GET ");
        req.extend_from_slice(config.path.as_bytes());
        req.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        req.extend_from_slice(host.as_bytes());
        req.extend_from_slice(b"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ");
        req.extend_from_slice(&key);
        req.extend_from_slice(b"\r\nSec-WebSocket-Version: 13\r\n");
        for (k, v) in config.headers.iter().chain(&signed) {
            req.extend_from_slice(k.as_bytes());
            req.extend_from_slice(b": ");
            req.extend_from_slice(v.as_bytes());
            req.extend_from_slice(b"\r\n");
        }
        req.extend_from_slice(b"\r\n");
        let r = self.io.send_raw(&req).await;
        self.io.wbuf = req;
        r?;
        let (a, b) = self.io.read_head().await?;
        let head = self.io.buf.get(a..b).unwrap_or_default();
        let mut lines = head.split(|&c| c == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l));
        let code = lines
            .next()
            .and_then(|l| l.strip_prefix(b"HTTP/1.1 ").or_else(|| l.strip_prefix(b"HTTP/1.0 ")))
            .and_then(|l| l.get(..3))
            .and_then(|c| std::str::from_utf8(c).ok())
            .and_then(|c| c.parse::<u16>().ok())
            .ok_or(Error::Protocol("an upgrade answer that is not HTTP"))?;
        if code != 101 {
            return Err(Error::Upgrade(code));
        }
        let (mut accept, mut websocket) = (None, false);
        for line in lines {
            let Some(colon) = line.iter().position(|&c| c == b':') else { continue };
            let (name, value) = line.split_at(colon);
            let value = value.get(1..).unwrap_or_default().trim_ascii();
            if name.eq_ignore_ascii_case(b"sec-websocket-accept") {
                accept = Some(value);
            } else if name.eq_ignore_ascii_case(b"upgrade") {
                websocket = value.eq_ignore_ascii_case(b"websocket");
            }
        }
        use sha1::Digest;
        let mut h = sha1::Sha1::new();
        h.update(&key);
        h.update(WS_GUID);
        let mut want = Vec::with_capacity(28);
        base64(&mut want, h.finalize().iter().copied());
        if !websocket || accept != Some(&want[..]) {
            return Err(Error::Protocol("an upgrade answer that does not match the request"));
        }
        Ok(())
    }

    /// A new request id: a random UUID.
    fn new_id(&mut self) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let (a, b) = (self.io.rng.next(), self.io.rng.next());
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&a.to_le_bytes());
        bytes[8..].copy_from_slice(&b.to_le_bytes());
        bytes[6] = (bytes[6] & 0x0F) | 0x40;
        bytes[8] = (bytes[8] & 0x3F) | 0x80;
        let mut i = 0;
        for (k, x) in bytes.iter().enumerate() {
            if matches!(k, 4 | 6 | 8 | 10) {
                if let Some(d) = self.id.get_mut(i) {
                    *d = b'-';
                }
                i += 1;
            }
            for nib in [x >> 4, x & 15] {
                if let Some(d) = self.id.get_mut(i) {
                    *d = HEX.get(nib as usize).copied().unwrap_or(b'0');
                }
                i += 1;
            }
        }
    }

    /// Starts a request's message: the format, then the request up to its
    /// arguments.
    fn begin_request(&mut self, op: &str, processor: &str) {
        self.io.begin();
        let w = &mut self.io.wbuf;
        w.push(MIME.len() as u8);
        w.extend_from_slice(MIME);
        w.extend_from_slice(b"{\"requestId\":{\"@type\":\"g:UUID\",\"@value\":\"");
        w.extend_from_slice(&self.id);
        w.extend_from_slice(b"\"},\"op\":\"");
        w.extend_from_slice(op.as_bytes());
        w.extend_from_slice(b"\",\"processor\":\"");
        w.extend_from_slice(processor.as_bytes());
        w.extend_from_slice(b"\",\"args\":{");
        if let Some(id) = &self.session {
            w.extend_from_slice(b"\"session\":\"");
            w.extend_from_slice(id);
            w.extend_from_slice(b"\",");
        }
    }

    /// Writes a request, whole.
    fn write_request<B: Bindings + ?Sized>(&mut self, req: &Req<'_, B>) -> Result<()> {
        let in_session = self.session.is_some();
        match *req {
            Req::Eval(script, bindings) => {
                self.begin_request("eval", if in_session { "session" } else { "" });
                let w = &mut self.io.wbuf;
                w.extend_from_slice(b"\"gremlin\":");
                write_str(w, script);
                w.extend_from_slice(b",\"language\":\"gremlin-groovy\"");
                if in_session {
                    w.extend_from_slice(if self.manage_transaction {
                        b",\"manageTransaction\":true".as_slice()
                    } else {
                        b",\"manageTransaction\":false".as_slice()
                    });
                }
                if bindings.count() > 0 {
                    w.extend_from_slice(b",\"bindings\":");
                    bindings.encode(w)?;
                }
                if !self.traversal_source.is_empty() {
                    w.extend_from_slice(b",\"aliases\":{\"g\":");
                    write_str(w, &self.traversal_source);
                    w.push(b'}');
                }
            }
            Req::Bytecode(_) | Req::Tx(_) => {
                if let Req::Bytecode(b) = req {
                    b.check()?;
                }
                self.begin_request("bytecode", if in_session { "session" } else { "traversal" });
                let w = &mut self.io.wbuf;
                w.extend_from_slice(b"\"gremlin\":");
                match *req {
                    Req::Bytecode(b) => crate::graphson::ToValue::to_value(b, w)?,
                    Req::Tx(what) => Bytecode::write_tx(w, what),
                    _ => {}
                }
                // The traversal source the bytecode is run on.
                w.extend_from_slice(b",\"aliases\":{\"g\":");
                write_str(w, if self.traversal_source.is_empty() { "g" } else { &self.traversal_source });
                w.push(b'}');
            }
            Req::Close => {
                self.begin_request("close", "session");
                // The comma after the session goes.
                self.io.wbuf.pop();
                self.io.wbuf.extend_from_slice(b"}}");
                return Ok(());
            }
        }
        let w = &mut self.io.wbuf;
        if let Some(ms) = self.evaluation_timeout_ms {
            w.extend_from_slice(b",\"evaluationTimeout\":{\"@type\":\"g:Int64\",\"@value\":");
            write_int(w, ms as i128);
            w.push(b'}');
        }
        w.extend_from_slice(b"}}");
        Ok(())
    }

    /// The answer to the server's challenge: SASL PLAIN.
    fn write_auth(&mut self) {
        // The session's id goes with the answer too.
        self.begin_request("authentication", if self.session.is_some() { "session" } else { "" });
        let w = &mut self.io.wbuf;
        w.extend_from_slice(b"\"saslMechanism\":\"PLAIN\",\"sasl\":\"");
        let plain = std::iter::once(0).chain(self.user.bytes()).chain(std::iter::once(0)).chain(self.password.bytes());
        base64(w, plain);
        w.extend_from_slice(b"\"}}");
    }

    /// Rewrites the request written as GraphSON as GraphBinary, when the
    /// connection speaks it.
    fn finish_request(&mut self) -> Result<()> {
        if !self.bin {
            return Ok(());
        }
        let json = self.io.wbuf.get(HEAD + 1 + MIME.len()..).unwrap_or_default();
        check(json, &mut self.parsed)?;
        self.tbuf.clear();
        graphbinary::transcode_request(Doc { json, parsed: &self.parsed }, &mut self.tbuf)?;
        self.io.wbuf.truncate(HEAD);
        self.io.wbuf.extend_from_slice(&self.tbuf);
        if self.tbuf.capacity() > 1 << 20 {
            self.tbuf = Vec::new();
        }
        Ok(())
    }

    /// Sends a request and reads its first reply.
    pub(crate) async fn submit<B: Bindings + ?Sized>(&mut self, req: Req<'_, B>) -> Result<()> {
        self.check()?;
        if self.streaming {
            // The results of the request before were let go of part-way.
            if let Err(e) = self.drain().await {
                return Err(self.fatal(e));
            }
        }
        self.empty();
        self.bulk = 0;
        self.new_id();
        self.write_request(&req)?;
        self.finish_request()?;
        if let Err(e) = self.io.send_frame(OP_BINARY).await {
            return Err(self.fatal(e));
        }
        if self.session.is_some() {
            self.session_sent = true;
        }
        let mut answered = false;
        loop {
            match self.read_reply().await {
                Ok(status::AUTHENTICATE) => {
                    if answered {
                        return Err(self.fatal(Error::Protocol("a second login challenge")));
                    }
                    answered = true;
                    if self.user.is_empty() && self.password.is_empty() {
                        // The server waits for an answer this side has not got.
                        self.close_now();
                        return Err(server_error(
                            status::UNAUTHORIZED,
                            "the server asks for a login, and none is configured".into(),
                            Vec::new(),
                        ));
                    }
                    self.write_auth();
                    if let Err(e) = self.finish_request() {
                        return Err(self.fatal(e));
                    }
                    if let Err(e) = self.io.send_frame(OP_BINARY).await {
                        return Err(self.fatal(e));
                    }
                }
                Ok(_) => return Ok(()),
                Err(e) => return Err(self.fatal(e)),
            }
        }
    }

    /// Reads and drops the rest of a request's replies.
    async fn drain(&mut self) -> Result<()> {
        while self.streaming {
            match self.read_reply().await {
                Ok(_) => {}
                // The request's own failure: it is over.
                Err(e) if !e.is_fatal() => {}
                Err(e) => return Err(e),
            }
        }
        self.empty();
        Ok(())
    }

    fn empty(&mut self) {
        self.cur = 0;
        self.end = 0;
        self.one = false;
        self.repeat = 0;
    }

    #[inline]
    fn doc(&self) -> Doc<'_> {
        Doc { json: self.io.buf.get(self.msg.0..self.msg.1).unwrap_or_default(), parsed: &self.parsed }
    }

    /// Reads the next reply to the request and sets its results up.
    async fn read_reply(&mut self) -> Result<u16> {
        self.streaming = false;
        self.empty();
        self.msg = self.io.read_message().await?;
        let payload = self.io.buf.get(self.msg.0..self.msg.1).unwrap_or_default();
        let r = if self.bin {
            let env = graphbinary::check(payload, &mut self.parsed, &mut self.scratch)?;
            parse_bin(self.doc(), &env, &self.id)?
        } else {
            check(payload, &mut self.parsed)?;
            parse(self.doc(), &self.id)?
        };
        self.cur = r.cur;
        self.end = r.end;
        self.one = r.one;
        self.streaming = r.code == status::PARTIAL_CONTENT;
        Ok(r.code)
    }

    /// The next item of a GraphBinary reply's results: how many times it
    /// stands, and where its value lies.
    #[inline(never)]
    fn bin_item(&mut self) -> Result<Option<(u64, usize)>> {
        if self.end == 0 {
            return Ok(None);
        }
        self.end -= 1;
        let (bulk, at, next) = graphbinary::result_item(self.doc(), self.cur)?;
        self.cur = next;
        Ok(Some((bulk, at)))
    }

    /// The next result of the reply being served, where its value lies.
    fn step(&mut self) -> Result<Option<usize>> {
        if self.repeat > 0 {
            self.repeat -= 1;
            return Ok(Some(self.repeat_at));
        }
        loop {
            let item = if self.bin {
                self.bin_item()?
            } else {
                let (item, next) = next_item(self.doc(), self.cur, self.end, self.one)?;
                self.cur = next;
                item
            };
            let Some((bulk, at)) = item else { return Ok(None) };
            if bulk == 0 {
                continue;
            }
            if bulk > 1 {
                self.bulk = self.bulk.saturating_add(bulk);
                if self.bulk > MAX_BULK {
                    return Err(Error::Protocol("traversers that stand for more items than the limit"));
                }
                self.repeat = bulk - 1;
                self.repeat_at = at;
            }
            return Ok(Some(at));
        }
    }

    /// The next result, reading the request's next reply when the one being
    /// served is done.
    pub(crate) async fn next(&mut self) -> Result<Option<usize>> {
        self.check()?;
        loop {
            match self.step() {
                Ok(Some(at)) => return Ok(Some(at)),
                Ok(None) => {}
                Err(e) => return Err(self.fatal(e)),
            }
            if !self.streaming {
                return Ok(None);
            }
            if let Err(e) = self.read_reply().await {
                return Err(self.fatal(e));
            }
        }
    }

    pub(crate) async fn query_opt<T: for<'a> FromValue<'a>, B: Bindings + ?Sized>(
        &mut self,
        req: Req<'_, B>,
    ) -> Result<Option<T>> {
        self.submit(req).await?;
        let Some(at) = self.next().await? else { return Ok(None) };
        let v = T::from_value(self.value(at)?)?;
        if self.next().await?.is_some() {
            return Err(Error::TooManyRows);
        }
        Ok(Some(v))
    }

    pub(crate) async fn query_all<T: for<'a> FromValue<'a>, B: Bindings + ?Sized>(
        &mut self,
        req: Req<'_, B>,
    ) -> Result<Vec<T>> {
        self.submit(req).await?;
        let mut out = Vec::new();
        while let Some(at) = self.next().await? {
            out.push(T::from_value(self.value(at)?)?);
        }
        Ok(out)
    }

    pub(crate) async fn for_each<B: Bindings + ?Sized, F>(&mut self, req: Req<'_, B>, mut f: F) -> Result<u64>
    where
        F: FnMut(Value<'_>) -> Result<()>,
    {
        self.submit(req).await?;
        let mut n = 0;
        while let Some(at) = self.next().await? {
            f(self.value(at)?)?;
            n += 1;
        }
        Ok(n)
    }

    pub(crate) async fn execute<B: Bindings + ?Sized>(&mut self, req: Req<'_, B>) -> Result<u64> {
        self.submit(req).await?;
        let mut n = 0;
        while self.next().await?.is_some() {
            n += 1;
        }
        Ok(n)
    }

    /// Starts a session: the requests after run in it, one after another,
    /// with the variables they leave.
    pub(crate) fn begin_session(&mut self, manage_transaction: bool) -> Result<()> {
        self.check()?;
        if self.session.is_some() {
            return Err(Error::Usage("a session is already open on this connection"));
        }
        let id = self.id;
        self.new_id();
        self.session = Some(self.id);
        self.id = id;
        self.manage_transaction = manage_transaction;
        self.session_sent = false;
        Ok(())
    }

    /// Commits or rolls back the session's transaction.
    pub(crate) async fn end_tx(&mut self, what: &'static str) -> Result<()> {
        if self.session.is_none() {
            return Err(Error::Usage("a transaction needs a session: call begin_session first"));
        }
        self.execute(Req::<()>::Tx(what)).await.map(drop)
    }

    /// Ends the session: the server closes it, rolling back what it has
    /// not committed.
    pub(crate) async fn end_session(&mut self) -> Result<()> {
        if self.session.is_none() {
            return Ok(());
        }
        let r = if self.session_sent { self.execute(Req::<()>::Close).await.map(drop) } else { self.check() };
        self.session = None;
        self.session_sent = false;
        if r.is_err() {
            // Where the session stands is unknown: closing the connection
            // ends it on the server.
            self.close_now();
        }
        r
    }

    pub(crate) fn in_session(&self) -> bool {
        self.session.is_some()
    }

    /// The value at `at` in the reply being served.
    #[inline]
    pub(crate) fn value(&self, at: usize) -> Result<Value<'_>> {
        if self.bin {
            return graphbinary::decode(self.doc(), at);
        }
        value_at(self.doc(), at)
    }

    /// The format the connection speaks.
    pub(crate) fn serializer(&self) -> Serializer {
        if self.bin { Serializer::GraphBinary } else { Serializer::GraphSON }
    }

    /// Sends a WebSocket ping and waits for its pong.
    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.check()?;
        let r = async {
            if self.streaming {
                self.drain().await?;
            }
            self.io.begin();
            self.io.wbuf.extend_from_slice(b"dbio");
            self.io.send_frame(OP_PING).await?;
            self.io.await_pong().await
        }
        .await;
        r.map_err(|e| self.fatal(e))
    }

    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.close_now();
        }
        e
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.close_now();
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
        if self.is_closed() || self.streaming || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.close_now();
        }
        !self.broken
    }

    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.streaming = false;
        self.empty();
        self.io.shutdown();
    }

    /// Writes a close frame, 1000 (normal), if the connection is open.
    fn write_close(&mut self) -> bool {
        if self.is_closed() {
            return false;
        }
        self.io.begin();
        self.io.wbuf.extend_from_slice(&1000u16.to_be_bytes());
        true
    }

    /// Says goodbye and closes.
    pub(crate) async fn close(&mut self) {
        if self.write_close() {
            let _ = self.io.send_frame(OP_CLOSE).await;
        }
        self.close_now();
    }

    /// Says goodbye if the socket takes it at once, and closes.
    pub(crate) fn drop_close(&mut self) {
        if self.write_close() {
            let _ = dbio_core::transport::poll_once(self.io.send_frame(OP_CLOSE));
        }
        self.close_now();
    }
}

/// The item after `cur` in a reply's results, as how many times it stands
/// and where its value lies, and where the one after it starts.
fn next_item(doc: Doc<'_>, cur: usize, end: usize, one: bool) -> Result<(Option<(u64, usize)>, usize)> {
    let (item, next) = if one {
        ((cur < end).then(|| Raw::at(doc, cur)), end)
    } else {
        let mut it = Items { doc, i: cur, end };
        let item = it.next();
        (item, it.i)
    };
    let Some(raw) = item else { return Ok((None, next)) };
    if raw.first() == b'{' {
        if let Value::Traverser(t) = decode(raw)? {
            let bulk = u64::try_from(t.bulk()?).map_err(|_| Error::Protocol("a traverser with a negative bulk"))?;
            let Node::J(raw) = t.n else { return Err(BAD_REPLY) };
            let at = raw.member("value").ok_or(Error::Protocol("a traverser without its value"))?.at;
            return Ok((Some((bulk, at)), next));
        }
    }
    Ok((Some((1, raw.at)), next))
}

fn server_error(code: u16, message: String, exceptions: Vec<String>) -> Error {
    Error::Server(Box::new(ServerError { code, message, exceptions }))
}

/// Reads a reply's envelope: its id, its status, and where its data lies.
fn parse(doc: Doc<'_>, id: &[u8; 36]) -> Result<Reply> {
    let root = Raw::at(doc, 0);
    if root.first() != b'{' {
        return Err(BAD_REPLY);
    }
    let same = match root.member("requestId").map(decode).transpose()? {
        Some(Value::String(s) | Value::Uuid(s)) => s.as_bytes().eq_ignore_ascii_case(id),
        _ => false,
    };
    if !same {
        return Err(Error::Protocol("a reply to another request"));
    }
    let st = root.member("status").ok_or(BAD_REPLY)?;
    let code = match st.member("code").map(decode).transpose()? {
        Some(Value::Int(c)) => u16::try_from(c).map_err(|_| BAD_REPLY)?,
        _ => return Err(BAD_REPLY),
    };
    match code {
        status::SUCCESS | status::PARTIAL_CONTENT | status::NO_CONTENT => {}
        status::AUTHENTICATE => return Ok(Reply { code, cur: 0, end: 0, one: false }),
        _ => {
            let message = match st.member("message").and_then(|m| m.str()) {
                Some(m) => m.as_str().trim().chars().take(4096).collect(),
                None => String::new(),
            };
            let mut exceptions = Vec::new();
            if let Some(Ok(Value::Map(m))) = st.member("attributes").map(decode) {
                if let Ok(Some(Value::List(l))) = m.value("exceptions") {
                    for e in l.iter().take(64) {
                        if let Ok(Value::String(s)) = e {
                            exceptions.push(s.as_str().to_owned());
                        }
                    }
                }
            }
            return Err(server_error(code, message, exceptions));
        }
    }
    let data = root.member("result").and_then(|r| r.member("data"));
    let Some(data) = data else { return Ok(Reply { code, cur: 0, end: 0, one: false }) };
    Ok(match decode(data)? {
        Value::Null => Reply { code, cur: 0, end: 0, one: false },
        Value::List(List { n: Node::J(raw) }) => Reply { code, cur: raw.at + 1, end: raw.end, one: false },
        _ => Reply { code, cur: data.at, end: data.end, one: true },
    })
}

/// Reads a GraphBinary reply's envelope, checked when it came.
fn parse_bin(doc: Doc<'_>, env: &Envelope, id: &[u8; 36]) -> Result<Reply> {
    if env.id.is_none() || env.id != uuid_bytes(id) {
        return Err(Error::Protocol("a reply to another request"));
    }
    let code = u16::try_from(env.code).map_err(|_| BAD_REPLY)?;
    match code {
        status::SUCCESS | status::PARTIAL_CONTENT | status::NO_CONTENT => {}
        status::AUTHENTICATE => return Ok(Reply { code, cur: 0, end: 0, one: false }),
        _ => {
            let message = env
                .message
                .and_then(|(a, b)| doc.json.get(a..b))
                .and_then(|m| std::str::from_utf8(m).ok())
                .map_or_else(String::new, |m| m.trim().chars().take(4096).collect());
            let mut exceptions = Vec::new();
            let attributes = Map { n: Node::B(Bin { doc, at: env.attributes }) };
            if let Ok(Some(Value::List(l))) = attributes.value("exceptions") {
                for e in l.iter().take(64) {
                    if let Ok(Value::String(s)) = e {
                        exceptions.push(s.as_str().to_owned());
                    }
                }
            }
            return Err(server_error(code, message, exceptions));
        }
    }
    let (cur, end, one) = graphbinary::results(doc, env.data)?;
    Ok(Reply { code, cur, end, one })
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, sock: S) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions { mode, root_cert: config.tls_ca.clone(), client_cert: None, client_key: None };
    sock.start_tls(&options, &config.host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}
