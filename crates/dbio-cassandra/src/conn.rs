//! The connection core: the protocol, written once over any transport.

use crate::cache::{Cache, Prepared};
use crate::config::{Compressor, Config, Tls};
use crate::error::{Error, Result, code};
use crate::io::Io;
use crate::lz4;
use crate::meta::{Columns, Meta};
use crate::proto::*;
use crate::ring::{Sharding, TABLET_PAYLOAD};
use crate::row::{FromRow, Params, Row, Span};
use crate::segment;
use dbio_core::buf::Reader;
use dbio_core::connect::Connect;

/// Where the metadata of the result being read is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Src {
    /// An unprepared query's own, in `Core::scratch`.
    Scratch,
    /// A prepared statement's, in the cache.
    Stmt(u32),
}

/// The result being read.
#[derive(Clone, Copy, Debug)]
struct Res {
    src: Src,
    /// Rows left in the page.
    left: usize,
    /// Where the next row starts in the body.
    pos: usize,
    columns: usize,
    /// The paging state's place in the body, when there are more pages.
    paging: Option<(usize, usize)>,
    /// The request that brought the page: its opcode.
    opcode: u8,
}

impl Res {
    const NONE: Res = Res { src: Src::Scratch, left: 0, pos: 0, columns: 0, paging: None, opcode: 0 };
}

/// The kind of a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum BatchKind {
    /// Logged: all of it is applied, or none, at the cost of a batch log
    /// write on the coordinator.
    #[default]
    Logged = 0,
    /// Unlogged: no batch log, so no such guarantee across partitions;
    /// within one partition it is atomic anyway.
    Unlogged = 1,
    /// Counter updates only.
    Counter = 2,
}

pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    broken: bool,
    compress: Option<Compressor>,
    /// The compressor's match table.
    lz_table: Vec<u32>,
    /// A compressed frame's body, decompressed.
    zin: Vec<u8>,
    /// A compressed request.
    zout: Vec<u8>,
    /// A request as v5's segments.
    sout: Vec<u8>,
    /// The body of the frame being served: its range in `zin` if it came
    /// compressed, in `io.buf` past the header otherwise.
    body_z: bool,
    body: (usize, usize),
    pub(crate) cache: Cache,
    /// An unprepared query's result columns.
    scratch: Meta,
    spans: Vec<Span>,
    res: Res,
    /// A request for a result's next page.
    pbuf: Vec<u8>,
    /// Where in `io.wbuf` the request's flags are, and where its paging
    /// state goes.
    flags_at: usize,
    page_at: usize,
    /// A batch being built.
    bbuf: Vec<u8>,
    bslots: Vec<u32>,
    bcount: u16,
    keyspace: String,
    pub(crate) consistency: u16,
    serial: Option<u16>,
    page_size: i32,
    /// On ScyllaDB, the shard the connection is served by and how the node
    /// splits its tokens.
    pub(crate) shard: Option<(u16, Sharding)>,
    /// On ScyllaDB, the node's shard-aware port (for TLS if the connection
    /// uses it): a connection there is served by the shard its source
    /// port names, `port % shards`. 0 where there is none.
    pub(crate) shard_port: u16,
    /// Whether statements are traced.
    pub(crate) tracing: bool,
    /// The trace of the last reply, if it was traced.
    pub(crate) trace_id: Option<[u8; 16]>,
    /// Where the last reply's tablet payload is in the frame, if it had
    /// one.
    tablet: Option<(usize, usize)>,
    /// Whether the last statement changed the schema.
    pub(crate) schema_changed: bool,
    /// Whether each statement's result columns have an id, so rows can come
    /// without them until they change: v5, or ScyllaDB's extension of v4.
    meta_ids: bool,
}

/// ScyllaDB's offer of v5's metadata ids on v4.
const USE_METADATA_ID: &str = "SCYLLA_USE_METADATA_ID";

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn").field("keyspace", &self.keyspace).field("closed", &self.broken).finish_non_exhaustive()
    }
}

/// An empty frame header, its length filled in once the body is written.
#[inline(always)]
fn header(out: &mut Vec<u8>, version: u8, opcode: u8) {
    out.extend_from_slice(&[version, 0, 0, 0, opcode, 0, 0, 0, 0]);
}

/// Writes a request's flags: a byte up to v4, an int from v5. Returns
/// where the low byte is, for a flag set later.
#[inline(always)]
fn put_flags(out: &mut Vec<u8>, version: u8, flags: u8) -> usize {
    if version >= 5 {
        out.extend_from_slice(&[0, 0, 0]);
    }
    out.push(flags);
    out.len() - 1
}

/// Fills in the length of the frame in `out`.
#[inline(always)]
fn finish(out: &mut [u8]) -> Result<()> {
    let n = out.len().checked_sub(HEADER).ok_or(Error::Usage("a frame without its header"))?;
    if n > crate::config::MAX_FRAME {
        return Err(Error::Usage("a request larger than the protocol's 256 MiB"));
    }
    if let Some(l) = out.get_mut(5..9) {
        l.copy_from_slice(&(n as u32).to_be_bytes());
    }
    Ok(())
}

impl<S: Connect> Core<S> {
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut last = None;
        for (host, port) in &config.hosts {
            match Self::open(config, host, *port).await {
                Ok(c) => return Ok(c),
                // A node that cannot be reached: try the next. Anything
                // else, as a refused login, is the same on every node.
                Err(e @ Error::Io(_)) => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or(Error::Config("no hosts")))
    }

    pub(crate) async fn open(config: &Config, host: &str, port: u16) -> Result<Self> {
        if config.protocol_version != 0 {
            return Self::open_version(config, host, port, config.protocol_version, 0).await;
        }
        if config.compression == Some(Compressor::Snappy) {
            // v5 compresses with LZ4 only.
            return Self::open_version(config, host, port, 4, 0).await;
        }
        match Self::open_version(config, host, port, 5, 0).await {
            // A node that does not speak v5 answers in the version it
            // speaks, or refuses with a protocol error.
            Err(Error::Protocol(_)) => {}
            Err(e) if e.code() == Some(code::PROTOCOL) => {}
            r => return r,
        }
        Self::open_version(config, host, port, 4, 0).await
    }

    /// Opens a connection to a ScyllaDB node's shard-aware port `port`
    /// from local port `from`, in the protocol `version` the node was
    /// found to speak (a second try from the same port could find it in
    /// TIME_WAIT).
    pub(crate) async fn open_from(config: &Config, host: &str, port: u16, from: u16, version: u8) -> Result<Self> {
        Self::open_version(config, host, port, version, from).await
    }

    async fn open_version(config: &Config, host: &str, port: u16, version: u8, from: u16) -> Result<Self> {
        if version >= 5 && config.compression == Some(Compressor::Snappy) {
            return Err(Error::Config("protocol v5 compresses with lz4 only"));
        }
        let mut stream = if from == 0 {
            S::connect_tcp(host, port, config.connect_timeout).await?
        } else {
            S::connect_tcp_from(host, port, from, config.connect_timeout).await?
        };
        stream.set_timeout(config.connect_timeout)?;
        if config.tls != Tls::Off {
            stream = start_tls(config, host, stream).await?;
        }
        let mut c = Core {
            io: Io::new(stream, config.max_frame),
            broken: false,
            compress: None,
            lz_table: Vec::new(),
            zin: Vec::new(),
            zout: Vec::new(),
            sout: Vec::new(),
            body_z: false,
            body: (0, 0),
            cache: Cache::new(config.statement_cache_size),
            scratch: Meta::default(),
            spans: Vec::new(),
            res: Res::NONE,
            pbuf: Vec::new(),
            flags_at: 0,
            page_at: 0,
            bbuf: Vec::new(),
            bslots: Vec::new(),
            bcount: 0,
            keyspace: String::new(),
            consistency: config.consistency as u16,
            serial: (config.serial_consistency != Consistency::Serial).then_some(config.serial_consistency as u16),
            page_size: config.page_size,
            shard: None,
            shard_port: 0,
            tracing: false,
            trace_id: None,
            tablet: None,
            schema_changed: false,
            meta_ids: version >= 5,
        };
        c.io.version = version;
        let r = async {
            c.startup(config).await?;
            if !config.keyspace.is_empty() {
                c.use_keyspace(&config.keyspace).await?;
            }
            c.io.stream.set_timeout(config.io_timeout)?;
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

    /// Asks what the node supports, says STARTUP, and logs in.
    async fn startup(&mut self, config: &Config) -> Result<()> {
        self.begin(OP_OPTIONS);
        let op = self.exchange().await?;
        if op != OP_SUPPORTED {
            return Err(Error::Protocol("an unexpected reply to OPTIONS"));
        }
        if let Some(c) = config.compression {
            if !supports(self.frame_body(), b"COMPRESSION", c.name().as_bytes()) {
                return Err(Error::Config("the node does not offer the compression asked for"));
            }
        }
        self.shard = sharding(self.frame_body());
        let key: &[u8] =
            if config.tls == Tls::Off { b"SCYLLA_SHARD_AWARE_PORT" } else { b"SCYLLA_SHARD_AWARE_PORT_SSL" };
        self.shard_port = supported(self.frame_body(), key)
            .and_then(|v| std::str::from_utf8(v).ok()?.parse().ok())
            .filter(|_| self.shard.is_some())
            .unwrap_or(0);
        // Newer ScyllaDB offers v5's ids of result columns on v4 too.
        let ids = self.io.version < 5 && supported(self.frame_body(), USE_METADATA_ID.as_bytes()).is_some();
        self.meta_ids |= ids;
        self.begin(OP_STARTUP);
        let mut pairs: [(&str, &str); 5] = [
            ("CQL_VERSION", "3.0.0"),
            ("DRIVER_NAME", "dbio"),
            ("DRIVER_VERSION", env!("CARGO_PKG_VERSION")),
            ("", ""),
            ("", ""),
        ];
        let mut n = 3;
        let more = [config.compression.map(|c| ("COMPRESSION", c.name())), ids.then_some((USE_METADATA_ID, ""))];
        for (at, p) in pairs.iter_mut().skip(3).zip(more.into_iter().flatten()) {
            *at = p;
            n += 1;
        }
        self.io.wbuf.put_short(n as u16);
        for (k, v) in pairs.iter().take(n) {
            self.io.wbuf.put_string(k);
            self.io.wbuf.put_string(v);
        }
        self.end()?;
        self.send(false).await?;
        if config.compression == Some(Compressor::Lz4) {
            self.lz_table = vec![0; lz4::TABLE];
        }
        let v5 = self.io.version >= 5;
        if !v5 {
            // Every frame after STARTUP goes compressed.
            self.compress = config.compression;
        }
        let op = self.read_reply().await?;
        if v5 {
            // Its reply comes as it is; everything after, in segments.
            if self.io.has_buffered() {
                return Err(Error::Protocol("bytes past the reply to STARTUP"));
            }
            self.io.framed = Some(config.compression == Some(Compressor::Lz4));
        }
        match op {
            OP_READY => return Ok(()),
            OP_AUTHENTICATE => {}
            _ => return Err(Error::Protocol("an unexpected reply to STARTUP")),
        }
        if config.user.is_empty() {
            return Err(Error::Auth("the node asks for a login and none is configured"));
        }
        // SASL PLAIN: PasswordAuthenticator never challenges; other
        // authenticators that take PLAIN may ask for it again.
        for _ in 0..4 {
            self.begin(OP_AUTH_RESPONSE);
            let w = &mut self.io.wbuf;
            let n = 2 + config.user.len() + config.password.len();
            w.extend_from_slice(&(n as i32).to_be_bytes());
            w.push(0);
            w.extend_from_slice(config.user.as_bytes());
            w.push(0);
            w.extend_from_slice(config.password.as_bytes());
            match self.exchange().await {
                Ok(OP_AUTH_SUCCESS) => return Ok(()),
                Ok(OP_AUTH_CHALLENGE) => continue,
                Ok(_) => return Err(Error::Protocol("an unexpected reply to AUTH_RESPONSE")),
                Err(e) => return Err(e),
            }
        }
        Err(Error::Auth("the node kept challenging the login"))
    }

    /// Makes `keyspace` the connection's.
    pub(crate) async fn use_keyspace(&mut self, keyspace: &str) -> Result<()> {
        self.check()?;
        self.begin(OP_QUERY);
        let w = &mut self.io.wbuf;
        let at = w.len();
        w.extend_from_slice(&[0; 4]);
        w.extend_from_slice(b"USE \"");
        for &b in keyspace.as_bytes() {
            if b == b'"' {
                w.push(b'"');
            }
            w.push(b);
        }
        w.push(b'"');
        let n = (w.len() - at - 4) as i32;
        if let Some(s) = w.get_mut(at..at + 4) {
            s.copy_from_slice(&n.to_be_bytes());
        }
        w.put_short(Consistency::One as u16);
        put_flags(w, self.io.version, 0);
        let r = self.exchange_result(Src::Scratch).await;
        r.map(|_| ())
    }

    // State.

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
        if self.is_closed() || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.close_now();
        }
        !self.broken
    }

    /// Ends the connection without waiting: the protocol has no goodbye.
    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.res = Res::NONE;
        self.io.shutdown();
    }

    pub(crate) fn keyspace(&self) -> &str {
        &self.keyspace
    }

    // Frames.

    #[inline(always)]
    fn begin(&mut self, opcode: u8) {
        self.io.wbuf.clear();
        header(&mut self.io.wbuf, self.io.version, opcode);
    }

    #[inline(always)]
    fn end(&mut self) -> Result<()> {
        finish(&mut self.io.wbuf)
    }

    /// Sends the request in `io.wbuf`, or with `page` the one in `pbuf`,
    /// compressing it first if the connection compresses.
    async fn send(&mut self, page: bool) -> Result<()> {
        let src = if page { &mut self.pbuf } else { &mut self.io.wbuf };
        if self.tracing && matches!(src.get(4), Some(&(OP_QUERY | OP_EXECUTE | OP_BATCH))) {
            if let Some(f) = src.get_mut(1) {
                *f |= FLAG_TRACING;
            }
        }
        let src = &*src;
        let bytes: &[u8] = match self.compress {
            Some(c) if src.len() > HEADER => {
                let (head, body) = src.split_at(HEADER);
                self.zout.clear();
                self.zout.extend_from_slice(head);
                if let Some(f) = self.zout.get_mut(1) {
                    *f |= FLAG_COMPRESSION;
                }
                match c {
                    Compressor::Lz4 => {
                        self.zout.extend_from_slice(&(body.len() as u32).to_be_bytes());
                        lz4::encode(&mut self.zout, body, &mut self.lz_table);
                    }
                    Compressor::Snappy => dbio_core::snappy::compress(body, &mut self.zout, &mut self.lz_table),
                }
                finish(&mut self.zout)?;
                &self.zout
            }
            _ => src,
        };
        let bytes: &[u8] = match self.io.framed {
            Some(lz) => {
                self.sout.clear();
                segment::write(&mut self.sout, bytes, if lz { Some(&mut self.lz_table) } else { None });
                &self.sout
            }
            None => bytes,
        };
        let r = Io::send(&mut self.io.stream, &mut self.io.interrupted, bytes).await;
        if self.sout.capacity() > crate::io::BUF_KEEP {
            self.sout = Vec::new();
        }
        if self.io.wbuf.capacity() > crate::io::BUF_KEEP {
            self.io.wbuf.shrink_to(4096);
        }
        r.map_err(|e| self.fatal(e))
    }

    /// Reads the reply to the request sent, returning its opcode; an ERROR
    /// is returned as [`Error::Db`].
    async fn read_reply(&mut self) -> Result<u8> {
        let r = self.read_frame().await;
        r.map_err(|e| self.fatal(e))
    }

    async fn read_frame(&mut self) -> Result<u8> {
        loop {
            let h = self.io.read_frame().await?;
            if h.stream < 0 {
                // An event; the connection registers for none, so a server
                // that sends one anyway is ignored.
                continue;
            }
            if h.stream != 0 {
                return Err(Error::Protocol("a reply on a stream nothing was sent on"));
            }
            self.body_z = h.flags & FLAG_COMPRESSION != 0;
            if self.body_z {
                const BAD: Error = Error::Protocol("a malformed compressed frame");
                let body = self.io.body();
                let n = match self.compress {
                    Some(Compressor::Lz4) => {
                        let (n, block) = body.split_first_chunk::<4>().ok_or(MALFORMED)?;
                        let n = u32::from_be_bytes(*n) as usize;
                        // An LZ4 block grows at most 255 times as it decodes;
                        // a claim past that is false, and would allocate for
                        // nothing.
                        if n > self.io.max_frame || n > 255 * block.len() + 16 {
                            return Err(MALFORMED);
                        }
                        self.zin.clear();
                        self.zin.resize(n, 0);
                        lz4::decode(&mut self.zin, block).map_err(|()| BAD)?;
                        n
                    }
                    Some(Compressor::Snappy) => {
                        let n = dbio_core::snappy::decompressed_len(body).map_err(|_| BAD)?;
                        // A Snappy element of at most five bytes copies at
                        // most 64.
                        if n > self.io.max_frame || n > 32 * body.len() + 16 {
                            return Err(MALFORMED);
                        }
                        self.zin.clear();
                        dbio_core::snappy::decompress(body, n, &mut self.zin).map_err(|_| BAD)?;
                        n
                    }
                    None => return Err(Error::Protocol("a compressed frame on a connection that compresses none")),
                };
                if self.zin.capacity() > crate::io::BUF_KEEP && n < crate::io::BUF_KEEP / 4 {
                    self.zin.shrink_to(n);
                }
            }
            let len = if self.body_z { self.zin.len() } else { h.len };
            // What the flags announce comes before the body proper.
            let mut r = Reader::new(if self.body_z { &self.zin } else { self.io.body() });
            let mut trace_id = None;
            let mut tablet = None;
            if h.flags & FLAG_TRACING != 0 {
                trace_id = Some(r.array::<16>().ok_or(MALFORMED)?);
            }
            if h.flags & FLAG_WARNING != 0 {
                r.string_list().ok_or(MALFORMED)?;
            }
            if h.flags & FLAG_CUSTOM_PAYLOAD != 0 {
                let n = r.short().ok_or(MALFORMED)?;
                for _ in 0..n {
                    let k = r.string().ok_or(MALFORMED)?;
                    let v = r.value().ok_or(MALFORMED)?;
                    if k == TABLET_PAYLOAD {
                        if let Some(v) = v {
                            let end = len - r.rest().len();
                            tablet = Some((end - v.len(), end));
                        }
                    }
                }
            }
            self.trace_id = trace_id;
            self.tablet = tablet;
            self.body = (len - r.rest().len(), len);
            if h.opcode == OP_ERROR {
                return Err(parse_error(self.frame_body(), self.io.version));
            }
            return Ok(h.opcode);
        }
    }

    /// The frame's whole body, before what its flags announce is skipped.
    #[inline(always)]
    fn frame_bytes(&self) -> &[u8] {
        if self.body_z { &self.zin } else { self.io.body() }
    }

    /// The body of the frame being served.
    #[inline(always)]
    fn frame_body(&self) -> &[u8] {
        self.frame_bytes().get(self.body.0..self.body.1).unwrap_or_default()
    }

    /// The tablet payload of the last reply, if it had one.
    pub(crate) fn tablet_payload(&self) -> Option<&[u8]> {
        let (a, b) = self.tablet?;
        self.frame_bytes().get(a..b)
    }

    /// The bind markers of `cql`'s prepared statement, if it is cached:
    /// for a session to learn how to route it.
    pub(crate) fn prepared_params(&self, cql: &str) -> Option<&Meta> {
        self.cache.peek(cql).and_then(|slot| self.cache.get(slot).ok()).map(|p| &p.params)
    }

    async fn exchange(&mut self) -> Result<u8> {
        self.end()?;
        self.send(false).await?;
        self.read_reply().await
    }

    // Results.

    async fn exchange_result(&mut self, src: Src) -> Result<i32> {
        let op = self.exchange().await?;
        self.result(op, src)
    }

    /// Reads a RESULT, readying its rows if it has any; returns its kind.
    fn result(&mut self, op: u8, src: Src) -> Result<i32> {
        let r = self.parse_result(op, src);
        r.map_err(|e| self.fatal(e))
    }

    fn parse_result(&mut self, op: u8, src: Src) -> Result<i32> {
        self.res = Res::NONE;
        if op != OP_RESULT {
            return Err(Error::Protocol("an unexpected reply to a statement"));
        }
        let body = if self.body_z {
            self.zin.get(self.body.0..self.body.1)
        } else {
            self.io.body().get(self.body.0..self.body.1)
        }
        .unwrap_or_default();
        let total = body.len();
        let mut r = Reader::new(body);
        let kind = r.i32().ok_or(MALFORMED)?;
        match kind {
            RESULT_ROWS => {
                let before = total - r.rest().len();
                let meta = match src {
                    Src::Scratch => &mut self.scratch,
                    Src::Stmt(slot) => &mut self.cache.get_mut(slot)?.result,
                };
                let h = meta.read_rows(&mut r)?;
                let columns = meta.len();
                if let (Some(id), Src::Stmt(slot)) = (h.new_metadata_id, src) {
                    // The table changed, and the node sent the new
                    // columns with the id to execute with from now on.
                    let p = self.cache.get_mut(slot)?;
                    p.meta_id.clear();
                    p.meta_id.extend_from_slice(id);
                }
                if h.columns != columns {
                    if src == Src::Scratch || !h.no_metadata {
                        return Err(MALFORMED);
                    }
                    // The table changed since the statement was prepared.
                    return Err(Error::Db(Box::new(crate::error::DbError {
                        code: code::UNPREPARED,
                        message: "the result's columns changed".into(),
                        ..Default::default()
                    })));
                }
                // The paging state follows the flags and the column count.
                let paging = h.paging_state.map(|p| (before + 12, p.len()));
                let n = r.i32().and_then(|n| usize::try_from(n).ok()).ok_or(MALFORMED)?;
                // Every value is at least its 4-byte length, so a count the
                // body cannot hold is false.
                if n > 0 && (h.columns == 0 || n > r.rest().len() / (4 * h.columns)) {
                    return Err(MALFORMED);
                }
                self.res = Res { src, left: n, pos: total - r.rest().len(), columns: h.columns, paging, opcode: 0 };
            }
            RESULT_SET_KEYSPACE => {
                let ks = r.string().ok_or(MALFORMED)?;
                if ks != self.keyspace.as_bytes() {
                    self.keyspace.clear();
                    self.keyspace.push_str(&String::from_utf8_lossy(ks));
                    // Unqualified tables in cached statements meant the old
                    // keyspace's.
                    self.cache.clear();
                }
            }
            RESULT_SCHEMA_CHANGE => {
                self.schema_changed = true;
                self.cache.clear();
            }
            RESULT_VOID | RESULT_PREPARED => {}
            _ => return Err(Error::Protocol("a result of an unknown kind")),
        }
        Ok(kind)
    }

    /// The slot of `cql`'s prepared statement, preparing it if it is not
    /// cached.
    async fn prepared(&mut self, cql: &str) -> Result<u32> {
        if let Some(s) = self.cache.lookup(cql) {
            return Ok(s);
        }
        self.prepare_new(cql, None).await
    }

    async fn prepare_new(&mut self, cql: &str, keep: Option<u32>) -> Result<u32> {
        self.begin(OP_PREPARE);
        self.io.wbuf.put_long_string(cql);
        if self.io.version >= 5 {
            self.io.wbuf.extend_from_slice(&0i32.to_be_bytes());
        }
        let op = self.exchange().await?;
        let p = self.parse_prepared(op, cql);
        let p = p.map_err(|e| self.fatal(e))?;
        Ok(self.cache.insert(p, keep))
    }

    fn parse_prepared(&self, op: u8, cql: &str) -> Result<Prepared> {
        let mut r = Reader::new(self.frame_body());
        if op != OP_RESULT || r.i32() != Some(RESULT_PREPARED) {
            return Err(Error::Protocol("an unexpected reply to PREPARE"));
        }
        let id = r.short_bytes().ok_or(MALFORMED)?.to_vec();
        let meta_id = if self.meta_ids { r.short_bytes().ok_or(MALFORMED)?.to_vec() } else { Vec::new() };
        let mut params = Meta::default();
        params.read_prepared(&mut r)?;
        let mut result = Meta::default();
        result.read_rows(&mut r)?;
        let mut p = Prepared::new(id, cql.into(), params, result);
        p.meta_id = meta_id;
        Ok(p)
    }

    /// Writes a QUERY's or EXECUTE's parameters after what `io.wbuf`
    /// holds, the values by `values`; records where a paging state goes.
    #[inline]
    fn put_params(&mut self, values: Option<u16>, skip_meta: bool) {
        let w = &mut self.io.wbuf;
        w.put_short(self.consistency);
        let mut flags = 0;
        if values.is_some() {
            flags |= Q_VALUES;
        }
        if skip_meta {
            flags |= Q_SKIP_METADATA;
        }
        if self.page_size > 0 {
            flags |= Q_PAGE_SIZE;
        }
        if self.serial.is_some() {
            flags |= Q_SERIAL;
        }
        self.flags_at = put_flags(w, self.io.version, flags);
        if let Some(n) = values {
            w.put_short(n);
        }
    }

    #[inline]
    fn put_params_tail(&mut self) {
        let w = &mut self.io.wbuf;
        if self.page_size > 0 {
            w.extend_from_slice(&self.page_size.to_be_bytes());
        }
        self.page_at = w.len();
        if let Some(s) = self.serial {
            w.put_short(s);
        }
    }

    /// Runs a statement: as QUERY without parameters, prepared and
    /// executed with them. Its result is readied in `res`; returns its
    /// kind.
    async fn run<P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<i32> {
        self.check()?;
        self.res = Res::NONE;
        self.schema_changed = false;
        let n = params.count();
        if n == 0 {
            self.begin(OP_QUERY);
            self.io.wbuf.put_long_string(cql);
            self.put_params(None, false);
            self.put_params_tail();
            let kind = self.exchange_result(Src::Scratch).await?;
            self.res.opcode = OP_QUERY;
            return Ok(kind);
        }
        let mut retries = 0;
        loop {
            let slot = self.prepared(cql).await?;
            let p = self.cache.get(slot)?;
            if p.params.len() != n {
                return Err(Error::Usage("the number of parameters is not the statement's"));
            }
            let w = &mut self.io.wbuf;
            w.clear();
            header(w, self.io.version, OP_EXECUTE);
            w.put_short_bytes(&p.id);
            if self.meta_ids {
                w.put_short_bytes(&p.meta_id);
            }
            // Without the id the node cannot say that the columns changed:
            // it has to send them each time, or the rows of a table altered
            // since would be read by the columns it had.
            self.put_params(Some(n as u16), self.meta_ids);
            let p = self.cache.get(slot)?;
            params.encode(&p.params, &mut self.io.wbuf)?;
            self.put_params_tail();
            match self.exchange_result(Src::Stmt(slot)).await {
                Ok(kind) => {
                    self.res.opcode = OP_EXECUTE;
                    return Ok(kind);
                }
                Err(e) if retries < REPREPARES && e.code() == Some(code::UNPREPARED) => {
                    // The node forgot the statement, or the table changed:
                    // prepare it again and run it again. It did not run.
                    retries += 1;
                    self.cache.remove(slot);
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Fetches the result's next page.
    async fn next_page(&mut self) -> Result<()> {
        let Some((at, len)) = self.res.paging.take() else { return Ok(()) };
        let src = self.res.src;
        let opcode = self.res.opcode;
        let body = if self.body_z { &self.zin[..] } else { self.io.body() };
        let state = body.get(self.body.0..self.body.1).and_then(|b| b.get(at..at + len)).ok_or(MALFORMED)?;
        let req = self.io.wbuf.get(HEADER..).unwrap_or_default();
        let (Some(head), Some(tail)) =
            (req.get(..self.page_at.saturating_sub(HEADER)), req.get(self.page_at.saturating_sub(HEADER)..))
        else {
            return Err(Error::Protocol("a page asked for without its request"));
        };
        let p = &mut self.pbuf;
        p.clear();
        header(p, self.io.version, opcode);
        p.extend_from_slice(head);
        if let Some(f) = p.get_mut(self.flags_at) {
            *f |= Q_PAGING_STATE;
        }
        p.extend_from_slice(&(len as i32).to_be_bytes());
        p.extend_from_slice(state);
        p.extend_from_slice(tail);
        finish(p)?;
        self.send(true).await?;
        let op = self.read_reply().await?;
        self.result(op, src)?;
        self.res.opcode = opcode;
        Ok(())
    }

    /// The next row's spans, fetching the next page when one ends.
    pub(crate) async fn next_row(&mut self) -> Result<bool> {
        loop {
            if self.res.left > 0 {
                self.res.left -= 1;
                let body = if self.body_z { &self.zin } else { self.io.body() }
                    .get(self.body.0..self.body.1)
                    .unwrap_or_default();
                let mut r = Reader::new(body.get(self.res.pos..).unwrap_or_default());
                self.spans.clear();
                for _ in 0..self.res.columns {
                    let start = body.len() - r.rest().len();
                    let span = match r.value() {
                        Some(Some(v)) => Span { start: (start + 4) as u32, len: v.len() as i32 },
                        Some(None) => Span { start: 0, len: -1 },
                        None => {
                            self.res = Res::NONE;
                            return Err(self.fatal(MALFORMED));
                        }
                    };
                    self.spans.push(span);
                }
                self.res.pos = body.len() - r.rest().len();
                return Ok(true);
            }
            if self.res.paging.is_none() {
                return Ok(false);
            }
            self.next_page().await?;
        }
    }

    /// The row whose spans `next_row` read.
    #[inline(always)]
    pub(crate) fn row(&self) -> Row<'_> {
        let meta = match self.res.src {
            Src::Scratch => &self.scratch,
            Src::Stmt(slot) => self.cache.get(slot).map_or(&self.scratch, |p| &p.result),
        };
        Row { body: self.frame_body(), spans: &self.spans, meta }
    }

    pub(crate) fn columns(&self) -> Columns<'_> {
        let meta = match self.res.src {
            Src::Scratch => &self.scratch,
            Src::Stmt(slot) => self.cache.get(slot).map_or(&self.scratch, |p| &p.result),
        };
        Columns { meta }
    }

    /// Whether the readied result says a lightweight transaction was
    /// applied: true for any result but one whose first column is
    /// `[applied]` and false.
    async fn applied(&mut self, kind: i32) -> Result<bool> {
        if kind != RESULT_ROWS {
            return Ok(true);
        }
        let named = self.columns().get(0).is_some_and(|c| c.name() == "[applied]");
        if !named || !self.next_row().await? {
            return Ok(true);
        }
        self.row().get::<bool, usize>(0)
    }

    // Statements.

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<bool> {
        let kind = self.run(cql, params).await?;
        let applied = self.applied(kind).await;
        self.res = Res::NONE;
        applied
    }

    pub(crate) async fn query<P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<()> {
        self.run(cql, params).await.map(|_| ())
    }

    pub(crate) async fn query_opt<R: FromRow, P: Params + ?Sized>(
        &mut self,
        cql: &str,
        params: &P,
    ) -> Result<Option<R>> {
        self.run(cql, params).await?;
        if !self.next_row().await? {
            return Ok(None);
        }
        let v = R::from_row(&self.row())?;
        if self.next_row().await? {
            self.res = Res::NONE;
            return Err(Error::TooManyRows);
        }
        Ok(Some(v))
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, cql: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        self.run(cql, params).await?;
        let mut n = 0;
        while self.next_row().await? {
            n += 1;
            if let Err(e) = f(&self.row()) {
                self.res = Res::NONE;
                return Err(e);
            }
        }
        Ok(n)
    }

    pub(crate) async fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<Vec<R>> {
        self.run(cql, params).await?;
        let mut out = Vec::with_capacity(self.res.left);
        while self.next_row().await? {
            match R::from_row(&self.row()) {
                Ok(v) => out.push(v),
                Err(e) => {
                    self.res = Res::NONE;
                    return Err(e);
                }
            }
        }
        Ok(out)
    }

    /// Prepares `cql` now, so its first run costs one round trip.
    pub(crate) async fn prepare(&mut self, cql: &str) -> Result<usize> {
        self.check()?;
        let slot = self.prepared(cql).await?;
        Ok(self.cache.get(slot)?.params.len())
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.check()?;
        self.begin(OP_OPTIONS);
        match self.exchange().await? {
            OP_SUPPORTED => Ok(()),
            _ => Err(self.fatal(Error::Protocol("an unexpected reply to OPTIONS"))),
        }
    }

    // Batches.

    pub(crate) fn batch_start(&mut self, kind: BatchKind) {
        self.bbuf.clear();
        header(&mut self.bbuf, self.io.version, OP_BATCH);
        self.bbuf.push(kind as u8);
        self.bbuf.put_short(0);
        self.bslots.clear();
        self.bcount = 0;
    }

    pub(crate) fn batch_len(&self) -> usize {
        self.bcount as usize
    }

    pub(crate) async fn batch_add<P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<()> {
        self.check()?;
        if self.bcount == u16::MAX {
            return Err(Error::Usage("more than 65535 statements in a batch"));
        }
        let n = params.count();
        let at = self.bbuf.len();
        if n == 0 {
            self.bbuf.push(0);
            self.bbuf.put_long_string(cql);
            self.bbuf.put_short(0);
        } else {
            let slot = self.prepared(cql).await?;
            let p = self.cache.get(slot)?;
            if p.params.len() != n {
                return Err(Error::Usage("the number of parameters is not the statement's"));
            }
            let b = &mut self.bbuf;
            b.push(1);
            b.put_short_bytes(&p.id);
            b.put_short(n as u16);
            if let Err(e) = params.encode(&p.params, b) {
                b.truncate(at);
                return Err(e);
            }
            self.bslots.push(slot);
        }
        self.bcount += 1;
        Ok(())
    }

    pub(crate) async fn batch_send(&mut self) -> Result<bool> {
        self.check()?;
        if self.bcount == 0 {
            return Err(Error::Usage("an empty batch"));
        }
        if let Some(c) = self.bbuf.get_mut(HEADER + 1..HEADER + 3) {
            c.copy_from_slice(&self.bcount.to_be_bytes());
        }
        self.bbuf.put_short(self.consistency);
        match self.serial {
            Some(s) => {
                put_flags(&mut self.bbuf, self.io.version, Q_SERIAL);
                self.bbuf.put_short(s);
            }
            None => {
                put_flags(&mut self.bbuf, self.io.version, 0);
            }
        }
        finish(&mut self.bbuf)?;
        let mut retries = 0;
        loop {
            // The batch is sent from `io.wbuf`, which it is swapped into so
            // the buffers keep their capacity.
            std::mem::swap(&mut self.io.wbuf, &mut self.bbuf);
            let r = async {
                self.send(false).await?;
                let op = self.read_reply().await?;
                self.result(op, Src::Scratch)
            }
            .await;
            std::mem::swap(&mut self.io.wbuf, &mut self.bbuf);
            match r {
                Ok(kind) => {
                    let applied = self.applied(kind).await;
                    self.res = Res::NONE;
                    return applied;
                }
                Err(e) if retries < REPREPARES && e.code() == Some(code::UNPREPARED) => {
                    // The node forgot a statement: prepare each again. A
                    // statement's id is a digest of its text, so the batch
                    // as written stands, unless the node says otherwise.
                    retries += 1;
                    for i in 0..self.bslots.len() {
                        let Some(&slot) = self.bslots.get(i) else { break };
                        let (old, cql) = match self.cache.get(slot) {
                            Ok(p) => (p.id.clone(), p.cql.clone()),
                            Err(_) => return Err(e),
                        };
                        self.cache.remove(slot);
                        let new = self.prepare_new(&cql, None).await?;
                        if self.cache.get(new)?.id != old {
                            return Err(e);
                        }
                        if let Some(s) = self.bslots.get_mut(i) {
                            *s = new;
                        }
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
}

/// How many times a statement the node says it does not have is prepared
/// again and run again. Once is not enough: a full cache on the node, or a
/// table being altered, can lose it again between the two.
const REPREPARES: u32 = 8;

/// What a node pushes to a connection registered for events.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Event {
    /// A node joined, left or moved: the topology is to be read again.
    Topology,
    /// A node came up (`true`) or went down.
    Status(std::net::IpAddr, bool),
    /// A keyspace's or a table's schema changed.
    Schema { keyspace: Box<str>, table: Option<Box<str>> },
}

impl<S: Connect> Core<S> {
    /// Registers the connection for topology, status and schema events.
    pub(crate) async fn register(&mut self) -> Result<()> {
        self.check()?;
        self.begin(OP_REGISTER);
        let w = &mut self.io.wbuf;
        w.put_short(3);
        for e in ["TOPOLOGY_CHANGE", "STATUS_CHANGE", "SCHEMA_CHANGE"] {
            w.put_string(e);
        }
        match self.exchange().await? {
            OP_READY => Ok(()),
            _ => Err(self.fatal(Error::Protocol("an unexpected reply to REGISTER"))),
        }
    }

    /// Whether something has arrived, or the connection ended, without
    /// waiting: an event to read.
    pub(crate) fn event_ready(&mut self) -> bool {
        !self.is_closed() && (self.io.has_buffered() || !self.io.stream.idle_ok())
    }

    /// Reads the frame that arrived: an event, or `None` for anything else.
    /// The connection must not compress.
    pub(crate) async fn read_event(&mut self) -> Result<Option<Event>> {
        self.check()?;
        let h = self.io.read_frame().await;
        let h = h.map_err(|e| self.fatal(e))?;
        if h.stream != -1 || h.opcode != OP_EVENT || h.flags & FLAG_COMPRESSION != 0 {
            return Ok(None);
        }
        let mut r = Reader::new(self.io.body());
        let kind = r.string().ok_or(MALFORMED)?;
        let change = r.string().ok_or(MALFORMED)?;
        Ok(Some(match kind {
            b"TOPOLOGY_CHANGE" => Event::Topology,
            b"STATUS_CHANGE" => {
                let n = r.u8().ok_or(MALFORMED)?;
                let ip = match (n, r.bytes(n as usize)) {
                    (4, Some(b)) => std::net::IpAddr::from(<[u8; 4]>::try_from(b).map_err(|_| MALFORMED)?),
                    (16, Some(b)) => std::net::IpAddr::from(<[u8; 16]>::try_from(b).map_err(|_| MALFORMED)?),
                    _ => return Err(MALFORMED),
                };
                Event::Status(ip, change == b"UP")
            }
            b"SCHEMA_CHANGE" => {
                let target = r.string().ok_or(MALFORMED)?;
                let keyspace = String::from_utf8_lossy(r.string().ok_or(MALFORMED)?).into();
                let table = match target {
                    b"TABLE" => Some(String::from_utf8_lossy(r.string().ok_or(MALFORMED)?).into()),
                    _ => None,
                };
                Event::Schema { keyspace, table }
            }
            _ => return Ok(None),
        }))
    }
}

/// The first value a SUPPORTED body lists under `key`.
fn supported<'a>(body: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    let mut r = Reader::new(body);
    let n = r.short()?;
    for _ in 0..n {
        let k = r.string()?;
        let m = r.short()?;
        let mut first = None;
        for _ in 0..m {
            let v = r.string()?;
            first = first.or(Some(v));
        }
        if k == key {
            return first;
        }
    }
    None
}

/// The shard a ScyllaDB connection is served by and how its node splits
/// tokens, from the SUPPORTED options; `None` for any other server, or a
/// split the driver does not know.
fn sharding(body: &[u8]) -> Option<(u16, Sharding)> {
    let num = |k: &[u8]| -> Option<u64> { std::str::from_utf8(supported(body, k)?).ok()?.parse().ok() };
    if supported(body, b"SCYLLA_SHARDING_ALGORITHM")? != b"biased-token-round-robin" {
        return None;
    }
    let (shard, shards, msb) = (num(b"SCYLLA_SHARD")?, num(b"SCYLLA_NR_SHARDS")?, num(b"SCYLLA_SHARDING_IGNORE_MSB")?);
    if shards == 0 || shards > u16::MAX as u64 || shard >= shards || msb > 63 {
        return None;
    }
    Some((shard as u16, Sharding { shards: shards as u16, ignore_msb: msb as u8 }))
}

/// Whether a SUPPORTED body lists `value` (in any case) under `key`.
fn supports(body: &[u8], key: &[u8], value: &[u8]) -> bool {
    let mut r = Reader::new(body);
    let Some(n) = r.short() else { return false };
    for _ in 0..n {
        let Some(k) = r.string() else { return false };
        let Some(m) = r.short() else { return false };
        for _ in 0..m {
            let Some(v) = r.string() else { return false };
            if k == key && v.eq_ignore_ascii_case(value) {
                return true;
            }
        }
    }
    false
}

/// The lifetime a [`Row`] borrows its connection for, as rows are read.
pub(crate) struct RawRows<'c, S> {
    pub(crate) core: &'c mut Core<S>,
}

impl<S: Connect> RawRows<'_, S> {
    #[inline]
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        if self.core.next_row().await? { Ok(Some(self.core.row())) } else { Ok(None) }
    }

    pub(crate) fn columns(&self) -> Columns<'_> {
        self.core.columns()
    }

    /// Reads to the end, page by page, counting the rows.
    pub(crate) async fn finish(&mut self) -> Result<u64> {
        let mut n = 0;
        while self.core.next_row().await? {
            n += 1;
        }
        Ok(n)
    }

    /// The opaque state that resumes the result after the current page,
    /// `None` on its last page.
    pub(crate) fn paging_state(&self) -> Option<&[u8]> {
        let (at, len) = self.core.res.paging?;
        self.core.frame_body().get(at..at + len)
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
    let options = TlsOptions { mode, root_cert: config.tls_ca.clone(), client_cert: None, client_key: None };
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
