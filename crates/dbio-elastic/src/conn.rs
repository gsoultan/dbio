//! The client core: the Elasticsearch and OpenSearch REST APIs, written
//! once over any transport.
//!
//! A client keeps one connection, to one node of the cluster, and sends
//! each request on it. A node that cannot be reached is passed over for the
//! dead timeout and the request sent to the next: any request whose
//! connection never opened, and a GET or a HEAD also when the connection
//! fails or the node answers 502, 503 or 504. A search, though a POST, is
//! sent again when a kept-alive connection turns out closed. A write that may have run is never sent twice, not even a PUT or a
//! DELETE: the second answer would be that the document is there already, or
//! is not there, and what another client wrote meanwhile would be undone.
//!
//! Each response is read whole into the connection's buffer and parsed
//! where it lies; what the client returns borrows it until the next
//! request. A SQL query or a scroll left before its end owes the cluster a
//! close of its cursor, sent before the client's next request.

use crate::config::{Config, Tls};
use crate::error::{DbError, Error, Result, server_text};
use crate::http::{Head, Io, path_escape, put_usize};
use crate::json;
use crate::result::{
    Bulk, BulkMeta, BulkResult, DocPos, HitPos, Info, ItemPos, MgetResult, MultiSearch, MultiSearchResult, Refresh,
    SearchMeta, SearchResult, Span, WriteMeta, WriteResult, get_source, mget_docs, msearch_ranges, publish_addresses,
};
use crate::row::{Binder, Cell, Column, FromRow, Params, Row, split_row};
use crate::value::{json_float, json_string};
use dbio_core::connect::Connect;
use dbio_core::kept::hung_up;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Whether a POST to `target` only reads. Not so `/_search/scroll` and a SQL
/// cursor: asked for twice, they skip a page.
fn reads(target: &[u8]) -> bool {
    let path = target.split(|&c| c == b'?').next().unwrap_or_default();
    let last = path.rsplit(|&c| c == b'/').next().unwrap_or_default();
    matches!(last, b"_search" | b"_msearch" | b"_mget" | b"_count")
}

/// How long closing a cursor or a scroll may wait for the server.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest error body read.
const MAX_ERROR: usize = 64 << 10;
/// Request bodies this long or longer are packed, with compression on.
const GZIP_MIN: usize = 1024;
/// A buffer for packing or unpacking grown past this is let go after use.
const GZIP_KEEP: usize = 1 << 20;
/// A point-in-time search's page, if its body gives no `size`.
const PIT_SIZE: u64 = 1000;

/// Spreads clients over the nodes: each starts at the next.
static NEXT_NODE: AtomicUsize = AtomicUsize::new(0);

/// A node of the cluster.
struct Node {
    host: String,
    port: u16,
    /// The `Host` header's value.
    host_header: String,
    /// Passed over until then: it failed.
    dead_until: Option<Instant>,
}

/// What the client owes the cluster before its next request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owes {
    Nothing,
    /// A SQL cursor left open: rows dropped before their end.
    Cursor,
    /// A scroll left open.
    Scroll,
    /// A point in time left open.
    Pit,
}

/// A client: its connection, and the results it lends.
pub(crate) struct Core<S> {
    config: Config,
    nodes: Vec<Node>,
    /// The node the connection is to, or is to be opened to.
    cur: usize,
    io: Option<Io<S>>,
    /// The read buffer of a connection let go, for the next.
    spare: Vec<u8>,
    /// The connection is to be closed before the next request: the server
    /// said so.
    reopen: bool,
    closed: bool,
    /// The `Authorization` header's value, if any.
    auth: String,
    /// The request: its method, its path and query (under the configured
    /// path), whether it has a body and whether that is NDJSON, and the
    /// request written whole.
    method: &'static str,
    target: Vec<u8>,
    req: Vec<u8>,
    /// A JSON body being written.
    body: Vec<u8>,
    /// Whether the cluster is OpenSearch: unknown until asked.
    opensearch: Option<bool>,
    owes: Owes,
    /// A SQL cursor or a scroll id.
    cursor: String,
    keep_alive: u64,
    /// Where results are: the body of the last response, and what was
    /// found in it.
    page: (usize, usize),
    hits: Vec<HitPos>,
    items: Vec<ItemPos>,
    scratch: Vec<u8>,
    search: SearchMeta,
    /// A SQL query's columns, the rows of the page in hand and the next to
    /// read, and the cells of the row read.
    cols: Vec<Column>,
    ncols: usize,
    rows: Vec<(u32, u32)>,
    next_row: usize,
    cells: Vec<Cell>,
    cell_scratch: Vec<u8>,
    /// Gzip: the packer, a request body packed, and a response unpacked.
    gz: dbio_core::gzip::Gzip,
    packed: Vec<u8>,
    unpacked: Vec<u8>,
    /// When the nodes were last asked for.
    last_sniff: Instant,
    /// The documents of an `_mget`, and the answers of an `_msearch`.
    docs: Vec<DocPos>,
    answers: Vec<(u32, u32)>,
    /// A point-in-time search: the body given, without its closing brace,
    /// and whether it has members, a `sort` and a `size`; the page's size;
    /// the last hit's `sort`, where the next page starts; and whether the
    /// last page came.
    pit_body: Vec<u8>,
    pit_members: bool,
    pit_sorted: bool,
    pit_sized: bool,
    pit_size: u64,
    after: Vec<u8>,
    pit_done: bool,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let node = self.nodes.get(self.cur).map(|n| n.host_header.as_str()).unwrap_or_default();
        f.debug_struct("Conn").field("node", &node).field("closed", &self.closed).finish_non_exhaustive()
    }
}

/// Makes room in `v` for `extra` more bytes, to a power of two, so a
/// request a byte longer than the last does not reallocate.
fn reserve(v: &mut Vec<u8>, extra: usize) {
    let need = v.len().saturating_add(extra);
    if v.capacity() < need {
        v.reserve(need.next_power_of_two() - v.len());
    }
}

/// Sets a cursor, scroll or point-in-time id, making room to a power of
/// two: ids grow a little as the cluster's counters do.
fn set_id(cursor: &mut String, id: &str) {
    cursor.clear();
    if cursor.capacity() < id.len() {
        cursor.reserve(id.len().next_power_of_two());
    }
    cursor.push_str(id);
}

/// Whether a value can go in a header as it is.
fn header_safe(s: &str) -> bool {
    !s.bytes().any(|c| c == b'\r' || c == b'\n' || c == 0)
}

/// Appends a path segment, escaped; `.` and `..` are escaped too, so they
/// are not taken as steps up the path.
fn seg(out: &mut Vec<u8>, s: &str) {
    if s == "." || s == ".." {
        for _ in 0..s.len() {
            out.extend_from_slice(b"%2E");
        }
    } else {
        path_escape(out, s.as_bytes());
    }
}

/// Appends a list of indices separated by commas, each escaped.
fn seg_list(out: &mut Vec<u8>, s: &str) {
    for (i, part) in s.split(',').enumerate() {
        if i > 0 {
            out.push(b',');
        }
        seg(out, part.trim());
    }
}

/// The `error.type` of an error's body, as it is, read without allocating.
fn error_type(b: &[u8]) -> &[u8] {
    let mut out: &[u8] = b"";
    let start = json::ws(b, 0);
    let _ = json::object(b, start, |k, s, _| {
        if k == b"error" && b.get(s) == Some(&b'{') {
            json::object(b, s, |k, s, e| {
                if k == b"type" && b.get(s) == Some(&b'"') {
                    out = b.get(s + 1..e.saturating_sub(1)).unwrap_or_default();
                }
                Ok(())
            })?;
        }
        Ok(())
    });
    out
}

/// The cluster's error, from a status other than 2xx and its body.
pub(crate) fn refused(status: u16, b: &[u8]) -> Error {
    let mut e = DbError { status, ..DbError::default() };
    let start = json::ws(b, 0);
    let mut cause = (String::new(), String::new());
    let parsed = b.get(start) == Some(&b'{')
        && json::object(b, start, |k, s, end| {
            if k != b"error" {
                return Ok(());
            }
            match b.get(s) {
                Some(b'"') => json::set_str(b, s, end, &mut e.reason)?,
                Some(b'{') => {
                    json::object(b, s, |k, s, end| {
                        let text = b.get(s) == Some(&b'"');
                        match k {
                            b"type" if text => json::set_str(b, s, end, &mut e.error_type)?,
                            b"reason" if text => json::set_str(b, s, end, &mut e.reason)?,
                            b"root_cause" if b.get(s) == Some(&b'[') => {
                                json::array(b, s, |s, _| {
                                    if !cause.0.is_empty() || b.get(s) != Some(&b'{') {
                                        return Ok(());
                                    }
                                    json::object(b, s, |k, s, end| {
                                        if b.get(s) == Some(&b'"') {
                                            match k {
                                                b"type" => json::set_str(b, s, end, &mut cause.0)?,
                                                b"reason" => json::set_str(b, s, end, &mut cause.1)?,
                                                _ => {}
                                            }
                                        }
                                        Ok(())
                                    })
                                    .map(drop)
                                })?;
                            }
                            _ => {}
                        }
                        Ok(())
                    })?;
                }
                _ => {}
            }
            Ok(())
        })
        .is_ok();
    if (cause.0 != e.error_type || cause.1 != e.reason) && !cause.0.is_empty() {
        e.root_cause = server_text::<1000>(format!("{}: {}", cause.0, cause.1).as_bytes());
    }
    e.reason = server_text::<1000>(e.reason.as_bytes());
    if !parsed || (e.error_type.is_empty() && e.reason.is_empty()) {
        e.body = server_text::<1000>(b);
    }
    Error::Db(Box::new(e))
}

impl<S: Connect> Core<S> {
    /// A client for `config`: connects and asks the cluster what it is.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = Core::new(config)?;
        c.info().await?;
        if c.config.sniff_on_start {
            c.sniff_now().await?;
        }
        Ok(c)
    }

    fn new(config: &Config) -> Result<Self> {
        let c = config;
        if [&c.user, &c.password, &c.api_key, &c.bearer, &c.path].iter().any(|s| !header_safe(s)) {
            return Err(Error::Config("a line break in a setting"));
        }
        let mut auth = String::new();
        if !c.api_key.is_empty() {
            auth.push_str("ApiKey ");
            auth.push_str(&c.api_key);
        } else if !c.bearer.is_empty() {
            auth.push_str("Bearer ");
            auth.push_str(&c.bearer);
        } else if !c.user.is_empty() {
            auth.push_str("Basic ");
            dbio_core::base64::encode(format!("{}:{}", c.user, c.password).as_bytes(), &mut auth);
        }
        let mut list = c.nodes.clone();
        if list.is_empty() {
            list.push(("localhost".into(), 9200));
        }
        let mut nodes = Vec::with_capacity(list.len());
        for (host, port) in list {
            if !header_safe(&host) {
                return Err(Error::Config("a line break in a setting"));
            }
            let host_header = if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") };
            nodes.push(Node { host, port, host_header, dead_until: None });
        }
        let cur = NEXT_NODE.fetch_add(1, Ordering::Relaxed) % nodes.len();
        Ok(Core {
            config: config.clone(),
            nodes,
            cur,
            io: None,
            spare: Vec::new(),
            reopen: false,
            closed: false,
            auth,
            method: "GET",
            target: Vec::with_capacity(256),
            req: Vec::with_capacity(1024),
            body: Vec::with_capacity(1024),
            opensearch: None,
            owes: Owes::Nothing,
            cursor: String::new(),
            keep_alive: 60,
            page: (0, 0),
            hits: Vec::new(),
            items: Vec::new(),
            scratch: Vec::new(),
            search: SearchMeta::default(),
            cols: Vec::new(),
            ncols: 0,
            rows: Vec::new(),
            next_row: 0,
            cells: Vec::new(),
            cell_scratch: Vec::new(),
            gz: dbio_core::gzip::Gzip::new(),
            packed: Vec::new(),
            unpacked: Vec::new(),
            last_sniff: Instant::now(),
            docs: Vec::new(),
            answers: Vec::new(),
            pit_body: Vec::new(),
            pit_members: false,
            pit_sorted: false,
            pit_sized: false,
            pit_size: PIT_SIZE,
            after: Vec::new(),
            pit_done: false,
        })
    }

    // ---- connections ------------------------------------------------------------

    /// Opens a connection to the current node.
    async fn open(&mut self) -> Result<()> {
        let c = &self.config;
        let node = self.nodes.get(self.cur).ok_or(Error::Closed)?;
        let mut stream = S::connect_tcp(&node.host, node.port, c.connect_timeout).await?;
        stream.set_timeout(c.connect_timeout)?;
        if c.tls != Tls::Off {
            stream = start_tls(c, &node.host, stream).await?;
        }
        stream.set_timeout(Some(c.read_timeout))?;
        self.io = Some(Io::new(stream, std::mem::take(&mut self.spare)));
        self.reopen = false;
        Ok(())
    }

    /// Closes the connection; the next request opens another.
    fn drop_io(&mut self) {
        if let Some(io) = self.io.take() {
            self.spare = io.close();
        }
    }

    fn check(&mut self) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self.reopen || self.io.as_ref().is_some_and(|io| io.interrupted) {
            // The server asked for it, or a response was left part-read.
            self.drop_io();
        }
        Ok(())
    }

    /// Passes the current node over for the dead timeout and moves to the
    /// next.
    fn mark_dead(&mut self) {
        let until = Instant::now() + self.config.dead_timeout;
        if let Some(n) = self.nodes.get_mut(self.cur) {
            n.dead_until = Some(until);
        }
        self.cur = (self.cur + 1) % self.nodes.len().max(1);
    }

    /// Before a connection is opened: moves to the first node from the
    /// current one that is not passed over, or, if all are, to the one
    /// passed over the longest ago.
    fn pick(&mut self) {
        let n = self.nodes.len();
        if n < 2 {
            return;
        }
        let now = Instant::now();
        let mut best = self.cur;
        let mut best_until = None::<Instant>;
        for i in 0..n {
            let at = (self.cur + i) % n;
            match self.nodes.get(at).and_then(|nd| nd.dead_until) {
                None => {
                    self.cur = at;
                    return;
                }
                Some(t) if t <= now => {
                    self.cur = at;
                    return;
                }
                Some(t) => {
                    if best_until.is_none_or(|b| t < b) {
                        best = at;
                        best_until = Some(t);
                    }
                }
            }
        }
        self.cur = best;
    }

    // ---- requests ---------------------------------------------------------------

    /// Starts a request: its method, and its target from the next calls.
    fn begin(&mut self, method: &'static str) -> &mut Vec<u8> {
        self.method = method;
        self.target.clear();
        &mut self.target
    }

    /// Writes the request: the method, the path, the current node's host,
    /// the credentials, and `body` if there is one.
    fn write_request(&mut self, body: Option<&[u8]>, ndjson: bool, packed: bool) {
        let body = if packed { Some(&self.packed[..]) } else { body };
        let r = &mut self.req;
        r.clear();
        let len = body.map_or(0, <[u8]>::len);
        reserve(r, len + self.auth.len() + self.config.path.len() + self.target.len() + 256);
        r.extend_from_slice(self.method.as_bytes());
        r.push(b' ');
        r.extend_from_slice(self.config.path.as_bytes());
        r.extend_from_slice(&self.target);
        r.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        if let Some(n) = self.nodes.get(self.cur) {
            r.extend_from_slice(n.host_header.as_bytes());
        }
        r.extend_from_slice(b"\r\nAccept: application/json\r\n");
        if self.config.compression {
            r.extend_from_slice(b"Accept-Encoding: gzip\r\n");
        }
        if packed {
            r.extend_from_slice(b"Content-Encoding: gzip\r\n");
        }
        if !self.auth.is_empty() {
            r.extend_from_slice(b"Authorization: ");
            r.extend_from_slice(self.auth.as_bytes());
            r.extend_from_slice(b"\r\n");
        }
        match body {
            Some(body) => {
                r.extend_from_slice(if ndjson {
                    b"Content-Type: application/x-ndjson\r\nContent-Length: "
                } else {
                    b"Content-Type: application/json\r\nContent-Length: "
                });
                put_usize(r, body.len());
                r.extend_from_slice(b"\r\n\r\n");
                r.extend_from_slice(body);
            }
            None if self.method == "POST" || self.method == "PUT" => {
                r.extend_from_slice(b"Content-Length: 0\r\n\r\n");
            }
            None => r.extend_from_slice(b"\r\n"),
        }
    }

    /// Sends the request begun, with `body`, and reads its response's head,
    /// moving to the next node as the module says.
    async fn send(&mut self, body: Option<&[u8]>, ndjson: bool) -> Result<Head> {
        let packed = self.config.compression && body.is_some_and(|b| b.len() >= GZIP_MIN);
        if let (true, Some(b)) = (packed, body) {
            self.packed.clear();
            self.gz.pack(b, &mut self.packed);
        }
        let r = self.send_loop(body, ndjson, packed).await;
        if self.packed.capacity() > GZIP_KEEP {
            self.packed = Vec::new();
        }
        r
    }

    async fn send_loop(&mut self, body: Option<&[u8]>, ndjson: bool, packed: bool) -> Result<Head> {
        let idempotent = matches!(self.method, "GET" | "HEAD");
        let no_body = self.method == "HEAD";
        let nodes = self.nodes.len();
        let safe = idempotent || reads(&self.target);
        let mut tries = 0;
        let mut stale_retry = true;
        loop {
            self.check()?;
            let fresh = self.io.is_none();
            if fresh {
                self.pick();
                if let Err(e) = self.open().await {
                    // The request never left: any request may go to the
                    // next node.
                    if !matches!(e, Error::Io(_)) {
                        return Err(e);
                    }
                    self.mark_dead();
                    tries += 1;
                    if tries >= nodes {
                        return Err(e);
                    }
                    continue;
                }
            }
            self.write_request(body, ndjson, packed);
            let Core { io, req, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            if !safe && !fresh && io.rest.is_long() && !io.stream.idle_ok() {
                self.drop_io();
                continue;
            }
            io.reset();
            let served = io.served;
            let r = async {
                io.flush(req).await?;
                io.read_head(no_body, |_, _| {}).await
            }
            .await;
            match r {
                Ok(h) => {
                    if idempotent && matches!(h.status, 502..=504) && tries + 1 < nodes {
                        self.drop_io();
                        self.mark_dead();
                        tries += 1;
                        continue;
                    }
                    self.reopen = h.close;
                    if let Some(n) = self.nodes.get_mut(self.cur) {
                        n.dead_until = None;
                    }
                    return Ok(h);
                }
                Err(e) => {
                    let stale = safe && !fresh && served > 0 && io.got == 0 && matches!(&e, Error::Io(e) if hung_up(e));
                    self.drop_io();
                    if stale && stale_retry {
                        // A kept-alive connection the server closed while it
                        // was idle: the request is sent again on another.
                        stale_retry = false;
                        continue;
                    }
                    if idempotent && matches!(e, Error::Io(_)) {
                        self.mark_dead();
                        tries += 1;
                        if tries < nodes {
                            continue;
                        }
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Reads the rest of the body; any error closes the connection.
    async fn rest(&mut self, max: usize) -> Result<(usize, usize)> {
        let io = self.io.as_mut().ok_or(Error::Closed)?;
        match io.rest(max).await {
            Ok(r) => Ok(r),
            Err(e) => {
                self.drop_io();
                Err(e)
            }
        }
    }

    fn slice(&self, r: (usize, usize)) -> &[u8] {
        self.io.as_ref().map(|io| io.slice(r)).unwrap_or_default()
    }

    /// Sends the request begun and reads its whole response; returns its
    /// status and its body's range, kept as the page results are read from.
    async fn exchange(&mut self, body: Option<&[u8]>, ndjson: bool) -> Result<u16> {
        let head = self.send(body, ndjson).await?;
        let max = if (200..300).contains(&head.status) { self.config.max_response } else { MAX_ERROR };
        let mut page = self.rest(max).await?;
        if head.gzip && page.1 > page.0 {
            page = self.gunzip(page, max)?;
        }
        self.page = page;
        Ok(head.status)
    }

    /// Unpacks the gzip body just read, in place.
    #[cold]
    fn gunzip(&mut self, r: (usize, usize), max: usize) -> Result<(usize, usize)> {
        let Core { io, unpacked, .. } = self;
        let io = io.as_mut().ok_or(Error::Closed)?;
        unpacked.clear();
        let res = dbio_core::gzip::gunzip(io.slice(r), max, unpacked)
            .map_err(|_| Error::Protocol("a malformed gzip body"))
            .and_then(|()| io.replace(r, unpacked));
        if unpacked.capacity() > GZIP_KEEP {
            *unpacked = Vec::new();
        }
        if res.is_err() {
            self.drop_io();
        }
        res
    }

    /// Sends the request begun, with `self.body` if `with_body`, and reads
    /// its whole response, which must be a success.
    async fn call(&mut self, with_body: bool) -> Result<&[u8]> {
        let body = std::mem::take(&mut self.body);
        let r = self.exchange(with_body.then_some(&body[..]), false).await;
        self.body = body;
        let status = r?;
        let b = self.slice(self.page);
        if (200..300).contains(&status) { Ok(b) } else { Err(refused(status, b)) }
    }

    /// Before a request: closes a cursor or a scroll left open.
    pub(crate) async fn settle(&mut self) {
        let owes = std::mem::replace(&mut self.owes, Owes::Nothing);
        if owes == Owes::Nothing || self.closed || self.cursor.is_empty() {
            return;
        }
        let b = &mut self.body;
        b.clear();
        reserve(b, self.cursor.len() + 32);
        let path = match owes {
            Owes::Cursor => {
                b.extend_from_slice(b"{\"cursor\":");
                json_string(b, &self.cursor);
                b.push(b'}');
                if self.opensearch == Some(true) { "/_plugins/_sql/close" } else { "/_sql/close" }
            }
            Owes::Pit => pit_close_body(b, &self.cursor, self.opensearch == Some(true)),
            _ => {
                b.extend_from_slice(b"{\"scroll_id\":[");
                json_string(b, &self.cursor);
                b.extend_from_slice(b"]}");
                "/_search/scroll"
            }
        };
        self.cursor.clear();
        let method = if owes == Owes::Cursor { "POST" } else { "DELETE" };
        self.begin(method).extend_from_slice(path.as_bytes());
        let read_timeout = self.config.read_timeout;
        let short = read_timeout.min(CLOSE_TIMEOUT);
        self.config.read_timeout = short;
        let ok = match self.io.as_mut() {
            Some(io) => io.stream.set_timeout(Some(short)).is_ok(),
            None => true,
        };
        let r = if ok { self.call(true).await.map(drop) } else { Err(Error::Closed) };
        self.config.read_timeout = read_timeout;
        let restored = match self.io.as_mut() {
            Some(io) => io.stream.set_timeout(Some(read_timeout)).is_ok(),
            None => true,
        };
        if r.as_ref().is_err_and(Error::is_fatal) || !restored {
            self.drop_io();
        }
    }

    /// Readies a request: what is owed is settled first.
    async fn ready(&mut self) -> Result<()> {
        self.settle().await;
        self.check()?;
        if let Some(every) = self.config.sniff_interval {
            if self.last_sniff.elapsed() >= every {
                // A failed sniff keeps the nodes known; it is tried again after
                // the interval.
                let _ = self.sniff_now().await;
                self.check()?;
            }
        }
        Ok(())
    }

    /// Asks the cluster for its nodes and uses them in place of those
    /// known; returns how many there are.
    pub(crate) async fn sniff(&mut self) -> Result<usize> {
        self.settle().await;
        self.check()?;
        self.sniff_now().await
    }

    async fn sniff_now(&mut self) -> Result<usize> {
        self.last_sniff = Instant::now();
        self.begin("GET").extend_from_slice(b"/_nodes/http?filter_path=nodes.*.http.publish_address");
        self.call(false).await?;
        let Core { io, page, nodes, cur, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        // Most often the nodes are those known: nothing is allocated then.
        let (mut found, mut same) = (0usize, true);
        publish_addresses(b, |host, port| {
            found += 1;
            same &= nodes.iter().any(|n| n.host == host && n.port == port);
        })?;
        if found == 0 || (same && found == nodes.len()) {
            return Ok(nodes.len());
        }
        let mut list: Vec<Node> = Vec::with_capacity(found);
        publish_addresses(b, |host, port| {
            if !header_safe(host) || list.iter().any(|n| n.host == host && n.port == port) {
                return;
            }
            let dead_until = nodes.iter().find(|n| n.host == host && n.port == port).and_then(|n| n.dead_until);
            let host_header = if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") };
            list.push(Node { host: host.to_owned(), port, host_header, dead_until });
        })?;
        if list.is_empty() {
            return Ok(nodes.len());
        }
        let now = nodes.get(*cur).and_then(|c| list.iter().position(|n| n.host == c.host && n.port == c.port));
        *nodes = list;
        match now {
            Some(i) => *cur = i,
            None => {
                // The node connected to is gone: the next request opens a
                // connection to one listed.
                *cur = NEXT_NODE.fetch_add(1, Ordering::Relaxed) % nodes.len().max(1);
                self.drop_io();
            }
        }
        Ok(self.nodes.len())
    }

    // ---- the cluster ------------------------------------------------------------

    pub(crate) async fn info(&mut self) -> Result<Info> {
        self.ready().await?;
        self.begin("GET").push(b'/');
        let b = self.call(false).await?;
        let info = Info::parse(b)?;
        self.opensearch = Some(info.is_opensearch());
        Ok(info)
    }

    /// Whether the cluster is OpenSearch, asked once.
    async fn is_opensearch(&mut self) -> Result<bool> {
        match self.opensearch {
            Some(o) => Ok(o),
            None => Ok(self.info().await?.is_opensearch()),
        }
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.ready().await?;
        self.begin("HEAD").push(b'/');
        self.call(false).await.map(drop)
    }

    /// Sends any request: `path` as it is to be sent, escaped, with its
    /// query; `body` JSON, or nothing if empty.
    pub(crate) async fn request(&mut self, method: &str, path: &str, body: &str) -> Result<&str> {
        let method = match method {
            "GET" => "GET",
            "HEAD" => "HEAD",
            "POST" => "POST",
            "PUT" => "PUT",
            "DELETE" => "DELETE",
            "PATCH" => "PATCH",
            _ => return Err(Error::Usage("an unknown HTTP method")),
        };
        if !path.starts_with('/') || path.bytes().any(|c| c <= b' ' || c == 0x7f) {
            return Err(Error::Usage("a path starts with / and has no spaces or control characters"));
        }
        self.ready().await?;
        self.begin(method).extend_from_slice(path.as_bytes());
        let ndjson = path.split('?').next().is_some_and(|p| p.ends_with("/_bulk") || p.ends_with("/_msearch"));
        let status = self.exchange((!body.is_empty()).then_some(body.as_bytes()), ndjson).await?;
        let b = self.slice(self.page);
        if !(200..300).contains(&status) {
            return Err(refused(status, b));
        }
        std::str::from_utf8(b).map_err(|_| Error::Protocol("a response that is not UTF-8"))
    }

    // ---- documents --------------------------------------------------------------

    /// Writes `doc` as the body.
    fn set_body(&mut self, doc: &str) {
        self.body.clear();
        reserve(&mut self.body, doc.len());
        self.body.extend_from_slice(doc.as_bytes());
    }

    fn add_query(&mut self, q: &str) {
        if !q.is_empty() {
            self.target.push(if self.target.contains(&b'?') { b'&' } else { b'?' });
            self.target.extend_from_slice(q.as_bytes());
        }
    }

    async fn write(&mut self, with_body: bool) -> Result<WriteResult<'_>> {
        self.call(with_body).await?;
        let Core { io, page, scratch, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        let meta = WriteMeta::parse(b, scratch)?;
        Ok(meta.get(b, scratch))
    }

    pub(crate) async fn index(
        &mut self,
        index: &str,
        id: &str,
        doc: &str,
        refresh: Refresh,
    ) -> Result<WriteResult<'_>> {
        self.ready().await?;
        let t = self.begin(if id.is_empty() { "POST" } else { "PUT" });
        t.push(b'/');
        seg(t, index);
        t.extend_from_slice(b"/_doc");
        if !id.is_empty() {
            t.push(b'/');
            seg(t, id);
        }
        self.add_query(refresh.query());
        self.set_body(doc);
        self.write(true).await
    }

    pub(crate) async fn create(
        &mut self,
        index: &str,
        id: &str,
        doc: &str,
        refresh: Refresh,
    ) -> Result<WriteResult<'_>> {
        if id.is_empty() {
            return Err(Error::Usage("create needs an id"));
        }
        self.ready().await?;
        let t = self.begin("PUT");
        t.push(b'/');
        seg(t, index);
        t.extend_from_slice(b"/_create/");
        seg(t, id);
        self.add_query(refresh.query());
        self.set_body(doc);
        self.write(true).await
    }

    pub(crate) async fn update(
        &mut self,
        index: &str,
        id: &str,
        partial: &str,
        upsert: bool,
        refresh: Refresh,
    ) -> Result<WriteResult<'_>> {
        self.ready().await?;
        let t = self.begin("POST");
        t.push(b'/');
        seg(t, index);
        t.extend_from_slice(b"/_update/");
        seg(t, id);
        self.add_query(refresh.query());
        let b = &mut self.body;
        b.clear();
        reserve(b, partial.len() + 32);
        b.extend_from_slice(b"{\"doc\":");
        b.extend_from_slice(partial.as_bytes());
        if upsert {
            b.extend_from_slice(b",\"doc_as_upsert\":true");
        }
        b.push(b'}');
        self.write(true).await
    }

    pub(crate) async fn delete(&mut self, index: &str, id: &str, refresh: Refresh) -> Result<WriteResult<'_>> {
        self.ready().await?;
        let t = self.begin("DELETE");
        t.push(b'/');
        seg(t, index);
        t.extend_from_slice(b"/_doc/");
        seg(t, id);
        self.add_query(refresh.query());
        self.write(false).await
    }

    pub(crate) async fn get(&mut self, index: &str, id: &str) -> Result<Option<&str>> {
        self.ready().await?;
        let t = self.begin("GET");
        t.push(b'/');
        seg(t, index);
        t.extend_from_slice(b"/_doc/");
        seg(t, id);
        let status = self.exchange(None, false).await?;
        let b = self.slice(self.page);
        if status == 404 {
            // A missing document, `{"found":false}`; a missing index is an
            // error.
            return if error_type(b) == b"index_not_found_exception" { Err(refused(status, b)) } else { Ok(None) };
        }
        if !(200..300).contains(&status) {
            return Err(refused(status, b));
        }
        Ok(get_source(b)?
            .map(|(s, e)| b.get(s as usize..e as usize).and_then(|t| std::str::from_utf8(t).ok()).unwrap_or_default()))
    }

    pub(crate) async fn create_index(&mut self, index: &str, body: &str) -> Result<()> {
        self.ready().await?;
        let t = self.begin("PUT");
        t.push(b'/');
        seg(t, index);
        self.set_body(body);
        self.call(!body.is_empty()).await.map(drop)
    }

    pub(crate) async fn delete_index(&mut self, indices: &str) -> Result<()> {
        if indices.trim().is_empty() {
            return Err(Error::Usage("no index named"));
        }
        self.ready().await?;
        let t = self.begin("DELETE");
        t.push(b'/');
        seg_list(t, indices);
        self.call(false).await.map(drop)
    }

    pub(crate) async fn index_exists(&mut self, index: &str) -> Result<bool> {
        self.ready().await?;
        let t = self.begin("HEAD");
        t.push(b'/');
        seg(t, index);
        match self.exchange(None, false).await? {
            200..=299 => Ok(true),
            404 => Ok(false),
            s => Err(refused(s, b"")),
        }
    }

    pub(crate) async fn refresh(&mut self, indices: &str) -> Result<()> {
        self.ready().await?;
        let t = self.begin("POST");
        if !indices.trim().is_empty() {
            t.push(b'/');
            seg_list(t, indices);
        }
        t.extend_from_slice(b"/_refresh");
        self.call(false).await.map(drop)
    }

    // ---- search -----------------------------------------------------------------

    /// Begins a POST to `/{index}/{api}`, or `/{api}` with no index.
    fn begin_index(&mut self, method: &'static str, index: &str, api: &str) {
        let t = self.begin(method);
        if !index.trim().is_empty() {
            t.push(b'/');
            seg_list(t, index);
        }
        t.extend_from_slice(api.as_bytes());
    }

    /// Reads the response in hand as a search's answer.
    fn read_search(&mut self) -> Result<SearchResult<'_>> {
        let Core { io, page, hits, scratch, search, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        *search = SearchMeta::parse(b, hits, scratch)?;
        Ok(SearchResult { b, scratch, meta: *search, hits })
    }

    /// The last search's answer again, read from the response in hand.
    pub(crate) fn last_search(&self) -> SearchResult<'_> {
        let b = self.io.as_ref().map(|io| io.slice(self.page)).unwrap_or_default();
        SearchResult { b, scratch: &self.scratch, meta: self.search, hits: &self.hits }
    }

    pub(crate) async fn search(&mut self, index: &str, body: &str) -> Result<SearchResult<'_>> {
        self.ready().await?;
        self.begin_index("POST", index, "/_search");
        self.set_body(body);
        self.call(!body.is_empty()).await?;
        self.read_search()
    }

    pub(crate) async fn count(&mut self, index: &str, query: &str) -> Result<u64> {
        self.ready().await?;
        self.begin_index("POST", index, "/_count");
        let b = &mut self.body;
        b.clear();
        if !query.is_empty() {
            reserve(b, query.len() + 16);
            b.extend_from_slice(b"{\"query\":");
            b.extend_from_slice(query.as_bytes());
            b.push(b'}');
        }
        let with_body = !query.is_empty();
        let b = self.call(with_body).await?;
        crate::result::count(b)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn knn(
        &mut self,
        index: &str,
        field: &str,
        vector: &[f32],
        k: u32,
        num_candidates: u32,
        filter: &str,
    ) -> Result<SearchResult<'_>> {
        let opensearch = self.is_opensearch().await?;
        self.ready().await?;
        let candidates = if num_candidates == 0 { k.saturating_mul(10).max(100) } else { num_candidates };
        let b = &mut self.body;
        b.clear();
        reserve(b, vector.len() * 12 + field.len() + filter.len() + 128);
        let mut nums = itoa(u64::from(k));
        b.extend_from_slice(b"{\"size\":");
        b.extend_from_slice(nums.as_bytes());
        if opensearch {
            b.extend_from_slice(b",\"query\":{\"knn\":{");
            json_string(b, field);
            b.extend_from_slice(b":{\"vector\":");
        } else {
            b.extend_from_slice(b",\"knn\":{\"field\":");
            json_string(b, field);
            b.extend_from_slice(b",\"query_vector\":");
        }
        b.push(b'[');
        for (i, &v) in vector.iter().enumerate() {
            if i > 0 {
                b.push(b',');
            }
            json_float(b, f64::from(v))?;
        }
        b.extend_from_slice(b"],\"k\":");
        b.extend_from_slice(nums.as_bytes());
        if !opensearch {
            nums = itoa(u64::from(candidates));
            b.extend_from_slice(b",\"num_candidates\":");
            b.extend_from_slice(nums.as_bytes());
        }
        if !filter.is_empty() {
            b.extend_from_slice(b",\"filter\":");
            b.extend_from_slice(filter.as_bytes());
        }
        b.extend_from_slice(if opensearch { b"}}}}" } else { b"}}" });
        self.begin_index("POST", index, "/_search");
        self.call(true).await?;
        self.read_search()
    }

    // ---- scroll -----------------------------------------------------------------

    pub(crate) async fn scroll(&mut self, index: &str, body: &str, keep_alive: Duration) -> Result<()> {
        self.ready().await?;
        self.keep_alive = keep_alive.as_secs().max(1);
        self.begin_index("POST", index, "/_search?scroll=");
        put_usize(&mut self.target, self.keep_alive as usize);
        self.target.push(b's');
        self.set_body(body);
        self.call(!body.is_empty()).await?;
        self.scroll_page()?;
        Ok(())
    }

    /// Reads a scroll's page, keeping its id.
    fn scroll_page(&mut self) -> Result<()> {
        let Core { io, page, hits, scratch, search, cursor, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        *search = SearchMeta::parse(b, hits, scratch)?;
        let id = search.scroll_id.get(b, scratch);
        // The id is usually the same from page to page.
        if !id.is_empty() && cursor != id {
            set_id(cursor, id);
        }
        if !self.cursor.is_empty() {
            self.owes = Owes::Scroll;
        }
        Ok(())
    }

    /// The scroll's next page: the one in hand at first, then each from
    /// the cluster. An empty page is the end, and clears the scroll.
    pub(crate) async fn scroll_next(&mut self, first: bool) -> Result<Option<SearchResult<'_>>> {
        if !first {
            if self.owes != Owes::Scroll || self.cursor.is_empty() {
                return Ok(None);
            }
            self.owes = Owes::Nothing;
            self.check()?;
            let b = &mut self.body;
            b.clear();
            reserve(b, self.cursor.len() + 48);
            b.extend_from_slice(b"{\"scroll\":\"");
            put_usize(b, self.keep_alive as usize);
            b.extend_from_slice(b"s\",\"scroll_id\":");
            json_string(b, &self.cursor);
            b.push(b'}');
            self.begin("POST").extend_from_slice(b"/_search/scroll");
            if let Err(e) = self.call(true).await {
                // The id is still good: it is cleared before the next
                // request.
                self.owes = Owes::Scroll;
                return Err(e);
            }
            self.scroll_page()?;
        }
        if self.hits.is_empty() {
            // The end: the scroll is cleared now.
            self.settle().await;
            return Ok(None);
        }
        let Core { io, page, hits, scratch, search, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        Ok(Some(SearchResult { b, scratch, meta: *search, hits }))
    }

    /// Clears a scroll at once.
    pub(crate) async fn scroll_close(&mut self) {
        if self.owes == Owes::Scroll {
            self.settle().await;
        }
    }

    // ---- point in time ----------------------------------------------------------

    /// Opens a point in time on `index`; the answer's id.
    async fn open_pit_now(&mut self, index: &str, keep_alive: Duration) -> Result<Span> {
        let opensearch = self.opensearch == Some(true);
        let secs = keep_alive.as_secs().max(1);
        self.begin_index(
            "POST",
            index,
            if opensearch { "/_search/point_in_time?keep_alive=" } else { "/_pit?keep_alive=" },
        );
        put_usize(&mut self.target, secs as usize);
        self.target.push(b's');
        self.call(false).await?;
        let Core { io, page, scratch, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        scratch.clear();
        let mut id = Span::default();
        json::object(b, crate::result::start(b)?, |k, s, e| {
            if k == b"id" || k == b"pit_id" {
                id = Span::of(b, s, e, scratch)?;
            }
            Ok(())
        })?;
        if id.is_empty() {
            return Err(Error::Protocol("a point in time with no id"));
        }
        Ok(id)
    }

    pub(crate) async fn open_pit(&mut self, index: &str, keep_alive: Duration) -> Result<&str> {
        self.is_opensearch().await?;
        self.ready().await?;
        let id = self.open_pit_now(index, keep_alive).await?;
        Ok(id.get(self.slice(self.page), &self.scratch))
    }

    pub(crate) async fn close_pit(&mut self, id: &str) -> Result<()> {
        let opensearch = self.is_opensearch().await?;
        self.ready().await?;
        let path = pit_close_body(&mut self.body, id, opensearch);
        self.begin("DELETE").extend_from_slice(path.as_bytes());
        self.call(true).await.map(drop)
    }

    /// Opens a point in time on `index` and reads the first page of
    /// `body`'s search in it.
    pub(crate) async fn pit_search(&mut self, index: &str, body: &str, keep_alive: Duration) -> Result<()> {
        let body = body.trim();
        let (mut sorted, mut size, mut bad) = (false, None, false);
        if !body.is_empty() {
            let b = body.as_bytes();
            let end = json::object(b, 0, |k, s, e| {
                match k {
                    b"sort" => sorted = true,
                    b"size" => size = b.get(s..e).and_then(json::int),
                    b"pit" | b"search_after" | b"scroll" => bad = true,
                    _ => {}
                }
                Ok(())
            })
            .map_err(|_| Error::Usage("a search body that is not a JSON object"))?;
            if end != b.len() {
                return Err(Error::Usage("a search body that is not a JSON object"));
            }
            if bad {
                return Err(Error::Usage("a point-in-time search sets its own pit and search_after"));
            }
        }
        if size.is_some_and(|n| n <= 0) {
            return Err(Error::Usage("a point-in-time search's size must be 1 or more"));
        }
        self.is_opensearch().await?;
        self.ready().await?;
        let id = self.open_pit_now(index, keep_alive).await?;
        let Core { io, page, scratch, cursor, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        set_id(cursor, id.get(b, scratch));
        self.owes = Owes::Pit;
        self.keep_alive = keep_alive.as_secs().max(1);
        let pb = &mut self.pit_body;
        pb.clear();
        if body.is_empty() {
            pb.push(b'{');
        } else {
            // Without its closing brace.
            pb.extend_from_slice(body.as_bytes().split_last().map(|(_, r)| r).unwrap_or_default());
            while pb.last().is_some_and(u8::is_ascii_whitespace) {
                pb.pop();
            }
        }
        self.pit_members = pb.last() != Some(&b'{');
        self.pit_sorted = sorted;
        self.pit_sized = size.is_some();
        self.pit_size = size.map_or(PIT_SIZE, |n| n as u64);
        self.after.clear();
        self.pit_done = false;
        self.pit_page().await
    }

    /// Reads the next page of a point-in-time search.
    async fn pit_page(&mut self) -> Result<()> {
        self.owes = Owes::Nothing;
        self.check()?;
        let opensearch = self.opensearch == Some(true);
        let b = &mut self.body;
        b.clear();
        reserve(b, self.pit_body.len() + self.cursor.len() + self.after.len() + 128);
        b.extend_from_slice(&self.pit_body);
        if self.pit_members {
            b.push(b',');
        }
        b.extend_from_slice(b"\"pit\":{\"id\":");
        json_string(b, &self.cursor);
        b.extend_from_slice(b",\"keep_alive\":\"");
        put_usize(b, self.keep_alive as usize);
        b.extend_from_slice(b"s\"}");
        if !self.pit_sorted {
            // A total order, so that search_after misses no hit: the shard
            // and the document on Elasticsearch, the document and its id
            // on OpenSearch.
            b.extend_from_slice(if opensearch {
                b",\"sort\":[\"_doc\",{\"_id\":\"asc\"}]"
            } else {
                b",\"sort\":[\"_shard_doc\"]"
            });
        }
        if !self.pit_sized {
            b.extend_from_slice(b",\"size\":");
            put_usize(b, self.pit_size as usize);
        }
        if !self.after.is_empty() {
            b.extend_from_slice(b",\"search_after\":");
            b.extend_from_slice(&self.after);
        }
        b.push(b'}');
        self.begin("POST").extend_from_slice(b"/_search");
        let r = self.call(true).await.map(drop);
        // The point in time is still open, whatever the answer: it is
        // closed before the next request.
        self.owes = Owes::Pit;
        r?;
        let Core { io, page, hits, scratch, search, cursor, after, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        *search = SearchMeta::parse(b, hits, scratch)?;
        let id = search.pit_id.get(b, scratch);
        if !id.is_empty() && cursor != id {
            set_id(cursor, id);
        }
        after.clear();
        if let Some(last) = hits.last() {
            let sort = last.sort(b).as_bytes();
            reserve(after, sort.len());
            after.extend_from_slice(sort);
        }
        self.pit_done = (self.hits.len() as u64) < self.pit_size || self.after.is_empty();
        Ok(())
    }

    /// The point-in-time search's next page: the one in hand at first,
    /// then each from the cluster. After the last, the point in time is
    /// closed.
    pub(crate) async fn pit_next(&mut self, first: bool) -> Result<Option<SearchResult<'_>>> {
        if self.owes != Owes::Pit || self.cursor.is_empty() {
            return Ok(None);
        }
        if !first {
            if self.pit_done {
                self.settle().await;
                return Ok(None);
            }
            self.pit_page().await?;
        }
        if self.hits.is_empty() {
            self.settle().await;
            return Ok(None);
        }
        let Core { io, page, hits, scratch, search, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        Ok(Some(SearchResult { b, scratch, meta: *search, hits }))
    }

    pub(crate) async fn pit_close(&mut self) {
        if self.owes == Owes::Pit {
            self.settle().await;
        }
    }

    // ---- many at once -----------------------------------------------------------

    pub(crate) async fn mget(&mut self, index: &str, ids: &[&str]) -> Result<MgetResult<'_>> {
        if ids.is_empty() {
            return Err(Error::Usage("no id given"));
        }
        if index.trim().is_empty() {
            return Err(Error::Usage("no index named"));
        }
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        reserve(b, ids.iter().map(|i| i.len() + 3).sum::<usize>() + 16);
        b.extend_from_slice(b"{\"ids\":[");
        for (i, id) in ids.iter().enumerate() {
            if i > 0 {
                b.push(b',');
            }
            json_string(b, id);
        }
        b.extend_from_slice(b"]}");
        self.begin_index("POST", index, "/_mget");
        self.read_mget().await
    }

    pub(crate) async fn mget_docs(&mut self, docs: &[(&str, &str)]) -> Result<MgetResult<'_>> {
        if docs.is_empty() {
            return Err(Error::Usage("no id given"));
        }
        self.ready().await?;
        let b = &mut self.body;
        b.clear();
        reserve(b, docs.iter().map(|(i, d)| i.len() + d.len() + 24).sum::<usize>() + 16);
        b.extend_from_slice(b"{\"docs\":[");
        for (i, (index, id)) in docs.iter().enumerate() {
            if i > 0 {
                b.push(b',');
            }
            b.extend_from_slice(b"{\"_index\":");
            json_string(b, index);
            b.extend_from_slice(b",\"_id\":");
            json_string(b, id);
            b.push(b'}');
        }
        b.extend_from_slice(b"]}");
        self.begin("POST").extend_from_slice(b"/_mget");
        self.read_mget().await
    }

    async fn read_mget(&mut self) -> Result<MgetResult<'_>> {
        self.call(true).await?;
        let Core { io, page, docs, scratch, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        mget_docs(b, docs, scratch)?;
        Ok(MgetResult { b, scratch, docs })
    }

    pub(crate) async fn msearch(&mut self, searches: &mut MultiSearch) -> Result<MultiSearchResult<'_>> {
        if searches.is_empty() {
            return Err(Error::Usage("an empty multi-search"));
        }
        self.ready().await?;
        self.begin("POST").extend_from_slice(b"/_msearch");
        let status = self.exchange(Some(&searches.buf), true).await?;
        searches.clear();
        let Core { io, page, hits, scratch, answers, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(refused(status, b));
        }
        let took = msearch_ranges(b, answers)?;
        Ok(MultiSearchResult { b, took, answers, hits, scratch })
    }

    // ---- bulk -------------------------------------------------------------------

    pub(crate) async fn bulk(&mut self, bulk: &mut Bulk, refresh: Refresh) -> Result<BulkResult<'_>> {
        if bulk.is_empty() {
            return Err(Error::Usage("an empty bulk"));
        }
        self.ready().await?;
        self.begin("POST").extend_from_slice(b"/_bulk");
        self.add_query(refresh.query());
        let status = self.exchange(Some(&bulk.buf), true).await?;
        bulk.clear();
        let Core { io, page, items, scratch, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(refused(status, b));
        }
        let meta = BulkMeta::parse(b, items, scratch)?;
        Ok(BulkResult { b, scratch, meta, items })
    }

    // ---- SQL --------------------------------------------------------------------

    /// Posts a SQL query, or the next page of one by its cursor, and reads
    /// the page.
    async fn sql_page(&mut self) -> Result<()> {
        let path: &[u8] =
            if self.opensearch == Some(true) { b"/_plugins/_sql?format=jdbc" } else { b"/_sql?format=json" };
        self.begin("POST").extend_from_slice(path);
        if let Err(e) = self.call(true).await {
            self.cursor.clear();
            return Err(e);
        }
        let Core { io, page, cols, ncols, rows, cursor, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        rows.clear();
        cursor.clear();
        let mut n = None;
        json::object(b, json::ws(b, 0), |k, s, e| {
            match k {
                b"columns" | b"schema" => {
                    let mut i = 0;
                    json::array(b, s, |s, _| {
                        if cols.len() == i {
                            cols.push(Column::default());
                        }
                        let col = cols.get_mut(i).ok_or(Error::Protocol("a column"))?;
                        col.name.clear();
                        col.type_name.clear();
                        json::object(b, s, |k, s, e| {
                            match k {
                                b"name" => json::set_str(b, s, e, &mut col.name)?,
                                b"type" => json::set_str(b, s, e, &mut col.type_name)?,
                                _ => {}
                            }
                            Ok(())
                        })?;
                        col.set_kind();
                        i += 1;
                        Ok(())
                    })?;
                    n = Some(i);
                }
                b"rows" | b"datarows" => {
                    json::array(b, s, |s, e| {
                        rows.push((s as u32, e as u32));
                        Ok(())
                    })?;
                }
                b"cursor" if b.get(s) == Some(&b'"') => json::set_str(b, s, e, cursor)?,
                _ => {}
            }
            Ok(())
        })?;
        if let Some(n) = n {
            *ncols = n;
        }
        self.next_row = 0;
        if !self.cursor.is_empty() {
            // A page with no rows is the end, whatever its cursor says: the
            // cursor is closed before the next request.
            self.owes = Owes::Cursor;
            if self.rows.is_empty() {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn sql_start<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        let opensearch = self.is_opensearch().await?;
        if opensearch && params.count() > 0 {
            return Err(Error::Usage("OpenSearch SQL takes no parameters"));
        }
        self.ready().await?;
        self.ncols = 0;
        let b = &mut self.body;
        b.clear();
        reserve(b, sql.len() + sql.len() / 8 + 64);
        b.extend_from_slice(b"{\"query\":");
        json_string(b, sql);
        if self.config.fetch_size > 0 {
            b.extend_from_slice(b",\"fetch_size\":");
            put_usize(b, self.config.fetch_size as usize);
        }
        if params.count() > 0 {
            b.extend_from_slice(b",\"params\":[");
            let mut binder = Binder { out: b, n: 0 };
            params.encode(&mut binder)?;
            b.push(b']');
        }
        b.push(b'}');
        self.sql_page().await
    }

    /// Reads the next row, or the end.
    async fn row(&mut self) -> Result<Option<Row<'_>>> {
        if self.next_row >= self.rows.len() {
            if self.owes != Owes::Cursor || self.cursor.is_empty() || self.rows.is_empty() {
                self.rows.clear();
                self.next_row = 0;
                return Ok(None);
            }
            self.owes = Owes::Nothing;
            self.check()?;
            let b = &mut self.body;
            b.clear();
            reserve(b, self.cursor.len() + 16);
            b.extend_from_slice(b"{\"cursor\":");
            json_string(b, &self.cursor);
            b.push(b'}');
            self.sql_page().await?;
            if self.rows.is_empty() {
                self.settle().await;
                return Ok(None);
            }
        }
        let at = self.next_row;
        self.next_row += 1;
        let Core { io, page, cols, ncols, rows, cells, cell_scratch, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        let (s, _) = rows.get(at).copied().unwrap_or_default();
        split_row(b, s as usize, *ncols, cells, cell_scratch)?;
        let cols = cols.get(..*ncols).unwrap_or_default();
        Ok(Some(Row { page: b, scratch: cell_scratch, cells, cols }))
    }

    pub(crate) async fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<RawRows<'_, S>> {
        self.sql_start(sql, params).await?;
        Ok(RawRows { core: self, count: 0 })
    }

    #[inline]
    pub(crate) fn columns(&self) -> &[Column] {
        self.cols.get(..self.ncols).unwrap_or_default()
    }

    pub(crate) async fn query_opt<R: FromRow, P: Params + ?Sized>(
        &mut self,
        sql: &str,
        params: &P,
    ) -> Result<Option<R>> {
        let mut rows = self.query(sql, params).await?;
        let first = match rows.next().await? {
            Some(r) => R::from_row(&r)?,
            None => return Ok(None),
        };
        if rows.next().await?.is_some() {
            return Err(Error::TooManyRows);
        }
        Ok(Some(first))
    }

    pub(crate) async fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<R>> {
        let mut rows = self.query(sql, params).await?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().await? {
            out.push(R::from_row(&r)?);
        }
        Ok(out)
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut rows = self.query(sql, params).await?;
        while let Some(r) = rows.next().await? {
            f(&r)?;
        }
        Ok(rows.count)
    }

    // ---- the client -------------------------------------------------------------

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    /// How many documents the last search matched.
    pub(crate) fn search_total(&self) -> u64 {
        self.search.total()
    }

    /// Whether a cursor or a scroll is left open.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn owes(&self) -> bool {
        self.owes != Owes::Nothing
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        let dead = self.io.as_mut().is_some_and(|io| io.interrupted || !io.stream.idle_ok());
        if dead {
            self.drop_io();
        }
        !self.closed
    }

    pub(crate) fn close_now(&mut self) {
        self.closed = true;
        self.drop_io();
    }

    /// Closes a cursor or a scroll left open, waiting a few seconds at
    /// most, and closes the connection.
    pub(crate) async fn close(&mut self) {
        self.settle().await;
        self.close_now();
    }

    /// Closes at once. A cursor or scroll left open expires on the cluster.
    pub(crate) fn drop_close(&mut self) {
        self.close_now();
    }
}

/// Writes the body that closes the point in time `id`; returns the path.
fn pit_close_body(b: &mut Vec<u8>, id: &str, opensearch: bool) -> &'static str {
    b.clear();
    reserve(b, id.len() + 32);
    if opensearch {
        b.extend_from_slice(b"{\"pit_id\":[");
        json_string(b, id);
        b.extend_from_slice(b"]}");
        "/_search/point_in_time"
    } else {
        b.extend_from_slice(b"{\"id\":");
        json_string(b, id);
        b.push(b'}');
        "/_pit"
    }
}

/// A number's decimal digits, on the stack.
struct Digits {
    d: [u8; 20],
    at: usize,
}

impl Digits {
    fn as_bytes(&self) -> &[u8] {
        self.d.get(self.at..).unwrap_or_default()
    }
}

fn itoa(mut n: u64) -> Digits {
    let mut d = Digits { d: [0; 20], at: 20 };
    loop {
        d.at -= 1;
        if let Some(c) = d.d.get_mut(d.at) {
            *c = b'0' + (n % 10) as u8;
        }
        n /= 10;
        if n == 0 || d.at == 0 {
            return d;
        }
    }
}

/// A SQL query's rows, read a page at a time.
pub(crate) struct RawRows<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    pub(crate) count: u64,
}

impl<S: Connect> RawRows<'_, S> {
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        let r = self.core.row().await?;
        if r.is_some() {
            self.count += 1;
        }
        Ok(r)
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.core.columns()
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.count)
    }
}

/// A scroll over a search's hits, a page at a time.
pub(crate) struct RawScroll<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    pub(crate) first: bool,
    pub(crate) total: u64,
}

impl<S: Connect> RawScroll<'_, S> {
    pub(crate) async fn next(&mut self) -> Result<Option<SearchResult<'_>>> {
        let first = std::mem::replace(&mut self.first, false);
        self.core.scroll_next(first).await
    }

    pub(crate) async fn close(&mut self) {
        self.first = false;
        self.core.scroll_close().await;
        self.core.hits.clear();
    }
}

/// A point-in-time search, a page at a time.
pub(crate) struct RawPit<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    pub(crate) first: bool,
    pub(crate) total: u64,
}

impl<S: Connect> RawPit<'_, S> {
    pub(crate) async fn next(&mut self) -> Result<Option<SearchResult<'_>>> {
        let first = std::mem::replace(&mut self.first, false);
        self.core.pit_next(first).await
    }

    pub(crate) async fn close(&mut self) {
        self.first = false;
        self.core.pit_close().await;
        self.core.hits.clear();
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, host: &str, sock: S) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions { mode, root_cert: config.tls_ca.clone(), client_cert: None, client_key: None };
    sock.start_tls(&options, host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("HTTPS needs this crate's tls feature"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors() {
        let e = refused(
            404,
            br#"{"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [x]"}],"type":"index_not_found_exception","reason":"no such index [x]"},"status":404}"#,
        );
        let d = e.as_db().unwrap();
        assert_eq!(
            (d.status, d.error_type.as_str(), d.reason.as_str()),
            (404, "index_not_found_exception", "no such index [x]")
        );
        assert!(d.root_cause.is_empty() && e.is_not_found());
        let e = refused(
            400,
            br#"{"error":{"root_cause":[{"type":"parse_exception","reason":"bad"}],"type":"search_phase_execution_exception","reason":"all shards failed"},"status":400}"#,
        );
        assert_eq!(e.as_db().unwrap().root_cause, "parse_exception: bad");
        assert_eq!(refused(400, br#"{"error":"plain","status":400}"#).as_db().unwrap().reason, "plain");
        assert_eq!(refused(502, b"Bad Gateway").to_string(), "elastic: 502: Bad Gateway");
    }

    #[test]
    fn paths() {
        let mut out = Vec::new();
        seg(&mut out, "..");
        out.push(b'/');
        seg(&mut out, "a b");
        out.push(b'/');
        seg_list(&mut out, "x, y*");
        assert_eq!(out, b"%2E%2E/a%20b/x,y%2A");
        assert_eq!(itoa(0).as_bytes(), b"0");
        assert_eq!(itoa(u64::MAX).as_bytes(), b"18446744073709551615");
    }
}
