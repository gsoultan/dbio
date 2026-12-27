//! The connection: the logon, statements and their cursors, and the
//! messages of replies.

use crate::cache::{Cache, StmtInfo};
use crate::config::{Config, Tls};
use crate::error::{DbError, Error, Result};
use crate::io::Io;
use crate::nego::Caps;
use crate::proto::types as ty;
use crate::proto::*;
use crate::row::{Binds, Column, FromRow, Loc, Params, Row, Span};
use crate::types::{BindCtx, TypeInfo, decode_text, rowid_text};
use dbio_core::connect::Connect;

/// What a statement is, by its first keyword.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Query,
    Dml,
    Plsql,
    /// DDL and the rest: parsed every time, never cached.
    Other,
}

/// Reads the first keyword, past comments and parentheses.
pub(crate) fn statement_kind(sql: &str) -> Kind {
    let mut s = sql;
    loop {
        s = s.trim_start_matches([' ', '\t', '\r', '\n', '(']);
        if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(i) => s = rest.get(i + 1..).unwrap_or_default(),
                None => return Kind::Other,
            }
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(i) => s = rest.get(i + 2..).unwrap_or_default(),
                None => return Kind::Other,
            }
        } else {
            break;
        }
    }
    let end = s.find(|c: char| !c.is_ascii_alphabetic()).unwrap_or(s.len());
    let word = s.get(..end).unwrap_or_default();
    let is = |w: &str| word.eq_ignore_ascii_case(w);
    if is("SELECT") || is("WITH") {
        Kind::Query
    } else if is("INSERT") || is("UPDATE") || is("DELETE") || is("MERGE") || is("UPSERT") {
        Kind::Dml
    } else if is("BEGIN") || is("DECLARE") || is("CALL") {
        Kind::Plsql
    } else {
        Kind::Other
    }
}

/// What the reply holds next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tok {
    /// A row, read.
    Row,
    /// The end of the reply.
    End,
}

/// What one message was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ev {
    Row,
    End,
    Other,
    /// The server waits for an acknowledgement before it goes on.
    Flush,
    /// A PL/SQL block's OUT binds, read.
    Out,
    /// A cached query was described anew, and its rows come in a form that
    /// cannot be told.
    Stale,
}

/// One value of a row as it lies in the message, before it is placed.
#[derive(Clone, Copy, Debug)]
enum Raw {
    /// Not sent: the same as the last row's.
    Repeat,
    Null,
    Clr(Clr),
    Rowid([u64; 4]),
    /// A cursor the statement opened: which of the reply's children.
    Cursor(u32),
    /// A native JSON value: its OSON image.
    Json(Clr),
}

/// The largest JSON value fetched, and the flag that fetches it inline.
const JSON_MAX: u32 = 32 << 20;
const LOB_PREFETCH: u64 = 0x0200_0000;

/// The most rows one array DML request carries.
const MAX_ITERS: usize = 65_535;
/// Bind values held past this are let go of after array DML.
const BIG_VALS: usize = 1 << 20;

/// A cursor a statement opened and handed back: a REF CURSOR OUT bind or
/// an implicit result, with its columns.
#[derive(Default)]
struct Child {
    cursor: u32,
    cols: Vec<Column>,
}

/// Where a result's columns are kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    /// The connection's own list, for statements not cached.
    Last,
    /// A cached statement's.
    Stmt(u32),
    /// A PL/SQL block's OUT binds.
    Out,
}

/// What the reply being read has said so far.
#[derive(Default)]
struct Reply {
    raws: Vec<Raw>,
    bitvec: Vec<u8>,
    has_bitvec: bool,
    /// Bind directions of a PL/SQL block: 32 in, 16 out, 48 both.
    dirs: Vec<u8>,
    nbinds: usize,
    /// Each bind's type and character set form, as sent.
    kinds: Vec<(u8, u8)>,
    /// The OUT and IN OUT binds, as columns of the row their values make.
    out_cols: Vec<Column>,
    /// Whether that row has come.
    out_ready: bool,
    /// The cursors the statement opened; the list is reused. The first
    /// `nchildren` are this reply's.
    children: Vec<Child>,
    nchildren: usize,
    /// Which of them are implicit results.
    implicit: (usize, usize),
    /// The rows of an array DML that failed, as the last reply listed
    /// them: offset, code, message. The list is reused; `nbatch` are this
    /// reply's.
    batch: Vec<(u32, u32, String)>,
    nbatch: usize,
    /// The reply is to a LOB operation: its data and return parameters
    /// are the LOB's.
    lob_op: bool,
    /// The LOB the last `lob` query found: its locator, which operations
    /// send and the server may update.
    lob_loc: Vec<u8>,
    /// What a LOB read returned, and the amount an operation reported.
    lob_data: Vec<u8>,
    lob_amount: Option<i64>,
    ended: bool,
    /// The reply is to a query run on its cached cursor.
    reused: bool,
    /// It described the query again, and not as the cache has it.
    stale: bool,
    code: u32,
    rows: u64,
    cursor: u32,
    err: Option<Box<DbError>>,
}

/// The protocol state of a connection over a transport `S`: everything a
/// connection does, written once as `async` code. The blocking
/// [`Conn`](crate::Conn) runs it over a blocking socket; the kinetio one
/// over kinetio's.
pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    /// The configured I/O timeout, put back after a longer wait.
    pub(crate) io_timeout: Option<std::time::Duration>,
    pub(crate) caps: Caps,
    pub(crate) acfl: (u8, u8),
    pub(crate) cache: Cache,
    reply: Reply,
    /// Counts statements run, so that a [`RefCursor`](crate::RefCursor)
    /// knows whether it is still the current reply's.
    pub(crate) epoch: u32,
    /// The session is a DRCP pooled server's.
    pub(crate) drcp: bool,
    /// Where each value of the current row lies.
    spans: Vec<Span>,
    /// Values sent in chunks, gathered; text converted to UTF-8; values a
    /// later row repeats.
    arena: Vec<u8>,
    text: Vec<u8>,
    hold: Vec<u8>,
    hold2: Vec<u8>,
    /// The columns of results that are not a cached statement's. The list
    /// is reused, so that the names' memory is.
    last_cols: Vec<Column>,
    /// The object and collection types described so far.
    types: Vec<std::sync::Arc<crate::object::ObjectType>>,
    pub(crate) src: Source,
    /// The cursor of the statement being run or read, and whether it is the
    /// connection's to close when done (not cached).
    cursor: u32,
    own_cursor: bool,
    needs_define: bool,
    /// The statement was parsed by the request whose reply is being read,
    /// into this cache slot if it is to be cached.
    parsing: bool,
    pending: Option<u32>,
    /// Bind descriptions, values, and values of `LONG` types.
    meta: Vec<u8>,
    vals: Vec<u8>,
    longs: Vec<u8>,
    /// A later row's bind types, compared with the first's.
    meta2: Vec<u8>,
    /// How many rows of values the request carries (array DML), each
    /// framed in `vals` as a message of its own when `framed`.
    iters: u32,
    framed: bool,
    /// The request asks for the errors of each row (array DML).
    want_batch_errors: bool,
    /// Array DML outside a transaction commits with its last request only.
    defer_commit: bool,
    /// The query is for a LOB's locator: not cached, its LOBs defined as
    /// locators rather than values.
    lob_query: bool,
    /// The LOB's type and character set form.
    lob_ty: (u8, u8),
    /// The rows array DML found errors in, across its requests.
    batch_errors: Vec<crate::error::BatchError>,
    nbatch_errors: usize,
    /// Cursors to close with the next request.
    close: Vec<u32>,
    pub(crate) tx_depth: u32,
    prefetch: u32,
    max_value: usize,
    affected: u64,
    pub(crate) version: u64,
    pub(crate) sid: u32,
    pub(crate) serial: u32,
    pub(crate) broken: bool,
    pub(crate) scratch: String,

    // Work dropped unfinished, settled before the next request.
    /// The rest of the reply being read.
    pub(crate) owed_rest: bool,
    /// Whole replies to requests already sent.
    pub(crate) owed_replies: u32,
    /// A transaction's rollback, at this depth, still to send.
    pub(crate) owed_rollback: Option<u32>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("session", &(self.sid, self.serial))
            .field("tx_depth", &self.tx_depth)
            .field("broken", &self.broken)
            .finish_non_exhaustive()
    }
}

/// Errors after which a cached cursor is parsed again and the statement
/// run once more: the cursor is gone or no longer matches its statement.
fn stale_cursor(code: u32) -> bool {
    matches!(code, 1001 | 1003 | 1007 | 932)
}

/// Errors that leave a cached cursor fit to run again: a constraint turned
/// a row down. After any other the statement is parsed afresh: the server
/// may have been parsing it again when it failed (a column was gone), and
/// its process crashes if that half-made cursor is run and fetched from.
fn keeps_cursor(code: u32) -> bool {
    matches!(code, 1 | 1400 | 1407 | 2290 | 2291 | 2292)
}

impl<S: Connect> Core<S> {
    /// Connects with a [`Config`], following the listener's redirects.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        if config.service.is_empty() && config.sid.is_empty() {
            return Err(Error::Config("no service name and no SID"));
        }
        let (mut host, mut port) = (config.host.clone(), config.port);
        let mut descriptor = String::new();
        for _ in 0..6 {
            config.descriptor(&host, port, &mut descriptor)?;
            let mut stream = S::connect_tcp(&host, port, config.connect_timeout).await?;
            stream.set_timeout(config.connect_timeout)?;
            if config.tls != Tls::Off {
                stream = start_tls(config, &host, stream).await?;
            }
            let mut conn = Core::new(stream, config);
            match conn.tns_connect(&descriptor).await {
                Ok(None) => {
                    if let Err(e) = conn.startup(config, &descriptor).await {
                        conn.close_now();
                        return Err(e);
                    }
                    conn.io.stream.set_timeout(config.io_timeout)?;
                    return Ok(conn);
                }
                Ok(Some(to)) => {
                    conn.close_now();
                    host = to.host;
                    port = to.port;
                }
                Err(e) => {
                    conn.close_now();
                    return Err(e);
                }
            }
        }
        Err(Error::Protocol("too many redirects"))
    }

    fn new(stream: S, config: &Config) -> Self {
        let max_value = config.max_value_size;
        Core {
            io: Io::new(stream, max_value.saturating_add(64 * 1024)),
            io_timeout: config.io_timeout,
            caps: Caps::default(),
            acfl: (0, 0),
            cache: Cache::new(config.statement_cache_capacity),
            reply: Reply { ended: true, ..Default::default() },
            epoch: 0,
            drcp: false,
            spans: Vec::with_capacity(16),
            arena: Vec::new(),
            text: Vec::new(),
            hold: Vec::new(),
            hold2: Vec::new(),
            last_cols: Vec::new(),
            types: Vec::new(),
            src: Source::Last,
            cursor: 0,
            own_cursor: false,
            needs_define: false,
            parsing: false,
            pending: None,
            meta: Vec::with_capacity(256),
            vals: Vec::with_capacity(1024),
            longs: Vec::new(),
            meta2: Vec::new(),
            iters: 1,
            framed: false,
            want_batch_errors: false,
            defer_commit: false,
            lob_query: false,
            lob_ty: (0, 0),
            batch_errors: Vec::new(),
            nbatch_errors: 0,
            close: Vec::new(),
            tx_depth: 0,
            prefetch: config.prefetch_rows,
            max_value,
            affected: 0,
            version: 0,
            sid: 0,
            serial: 0,
            broken: false,
            scratch: String::new(),
            owed_rest: false,
            owed_replies: 0,
            owed_rollback: None,
        }
    }

    /// The negotiations and the logon.
    async fn startup(&mut self, config: &Config, descriptor: &str) -> Result<()> {
        if self.wants_ano() {
            self.ano(config.native_encryption, config.native_checksum, config.kerberos).await?;
        } else if config.kerberos {
            return Err(Error::Auth("Kerberos needs the advanced negotiation, which the server did not ask for"));
        } else if config.native_encryption == crate::NativeSecurity::Required
            || config.native_checksum == crate::NativeSecurity::Required
        {
            return Err(Error::Auth("native network security is required, and the server offers no negotiation"));
        }
        self.protocol().await?;
        self.data_types().await?;
        let drcp =
            (config.pooled && config.role == crate::Role::None).then_some((config.cclass.as_str(), config.purity));
        self.drcp = drcp.is_some();
        self.authenticate(config, descriptor, drcp).await
    }

    /// Sends the request in the write buffer and reads its reply's
    /// dictionary (message 8) into `out`, for the logon.
    pub(crate) async fn call_dict(&mut self, out: &mut crate::auth::Dict) -> Result<()> {
        self.send_req().await?;
        let big = self.caps.big_chunks;
        loop {
            let caps = &self.caps;
            let reply = &mut self.reply;
            let done = self
                .io
                .parse(big, |r| {
                    let t = r.u8()?;
                    if t == MSG_PARAMETER {
                        let n = r.count(1 << 16)?;
                        out.clear();
                        for _ in 0..n {
                            let (k, v, flag) = r.key_val()?;
                            let k = String::from_utf8_lossy(k).trim().to_string();
                            if !out.iter().any(|(x, _, _)| *x == k) {
                                out.push((k, String::from_utf8_lossy(v).into_owned(), flag));
                            }
                        }
                        return Ok(false);
                    }
                    r.p -= 1;
                    common(r, reply, caps).map(|ev| ev == Ev::End)
                })
                .await
                .map_err(|e| self.fatal(e))?;
            if done {
                break;
            }
        }
        match self.reply.err.take() {
            Some(e) => Err(Error::Db(e)),
            None => Ok(()),
        }
    }

    // ---- the connection's state -------------------------------------------

    /// Marks the connection unusable after an error that leaves it in an
    /// unknown state.
    #[cold]
    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.broken = true;
            self.io.shutdown();
        }
        e
    }

    /// Fails on a closed connection; otherwise reads what dropped work still
    /// has coming, so a new request can be written.
    #[inline]
    pub(crate) async fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.broken = true;
        }
        if self.broken {
            return Err(Error::Closed);
        }
        if self.owed_rest || self.owed_replies > 0 || self.owed_rollback.is_some() {
            self.settle().await?;
        }
        Ok(())
    }

    /// Reads and discards the replies dropped work left, then sends a
    /// rollback a dropped transaction left to send.
    #[cold]
    pub(crate) async fn settle(&mut self) -> Result<()> {
        if std::mem::take(&mut self.owed_rest) {
            self.drain().await?;
            self.release_cursor();
        }
        while self.owed_replies > 0 {
            self.owed_replies -= 1;
            self.start_reply();
            self.drain().await?;
        }
        if let Some(depth) = self.owed_rollback.take() {
            if let Err(e) = self.rollback_now(depth).await {
                if e.is_fatal() {
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// Whether the connection can no longer be used.
    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    /// Whether the connection is idle, with no transaction and nothing
    /// unread: what a pool may lend again as it is.
    pub(crate) fn is_idle(&self) -> bool {
        !self.is_closed()
            && self.tx_depth == 0
            && !self.owed_rest
            && self.owed_replies == 0
            && self.owed_rollback.is_none()
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        if self.is_closed() || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.broken = true;
        }
        !self.broken
    }

    pub(crate) fn in_transaction(&self) -> bool {
        self.tx_depth > 0
    }

    pub(crate) fn affected_rows(&self) -> u64 {
        self.affected
    }

    /// The server's version: `(23, 0, 0, 0, 0)` and so on.
    pub(crate) fn server_version(&self) -> (u8, u8, u8, u8, u8) {
        let v = self.version;
        if (v >> 24 & 0xff) >= 18 {
            (
                (v >> 24 & 0xff) as u8,
                (v >> 16 & 0xff) as u8,
                (v >> 12 & 0xf) as u8,
                (v >> 4 & 0xff) as u8,
                (v & 0xf) as u8,
            )
        } else {
            (
                (v >> 24 & 0xff) as u8,
                (v >> 20 & 0xf) as u8,
                (v >> 12 & 0xff) as u8,
                (v >> 8 & 0xf) as u8,
                (v & 0xff) as u8,
            )
        }
    }

    pub(crate) fn columns(&self) -> &[Column] {
        match self.src {
            Source::Last => &self.last_cols,
            Source::Stmt(slot) => self.cache.info(slot).map(|i| i.columns.as_slice()).unwrap_or_default(),
            Source::Out => &self.reply.out_cols,
        }
    }

    /// Lets go of the cursors the last statement opened and nobody took:
    /// they are closed with the next request.
    fn drop_children(&mut self) {
        let n = self.reply.nchildren;
        for c in self.reply.children.iter_mut().take(n) {
            if c.cursor != 0 {
                self.close.push(c.cursor);
                c.cursor = 0;
            }
        }
        self.reply.nchildren = 0;
        self.reply.implicit = (0, 0);
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// The implicit results of the last statement, in the order it
    /// returned them.
    pub(crate) fn implicit_results(&self) -> impl ExactSizeIterator<Item = crate::types::RefCursor> + use<S> {
        let (from, n) = self.reply.implicit;
        let epoch = self.epoch;
        (from..from + n).map(move |i| crate::types::RefCursor { idx: i as u32, epoch })
    }

    /// Reads the rows of a cursor the last statement opened.
    pub(crate) async fn cursor_rows(&mut self, cur: crate::types::RefCursor) -> Result<RawRows<'_, S>> {
        self.check().await?;
        let idx = cur.idx as usize;
        if cur.epoch != self.epoch || idx >= self.reply.nchildren {
            return Err(Error::CursorGone);
        }
        let Some(child) = self.reply.children.get_mut(idx) else { return Err(Error::CursorGone) };
        if child.cursor == 0 {
            return Err(Error::CursorGone);
        }
        let cursor = std::mem::take(&mut child.cursor);
        std::mem::swap(&mut self.last_cols, &mut child.cols);
        self.release_cursor();
        self.src = Source::Last;
        attach_types(&mut self.last_cols, &self.types);
        self.cursor = cursor;
        self.own_cursor = true;
        self.needs_define = self.last_cols.iter().any(|c| needs_define(c.info.ty));
        self.spans.clear();
        self.reply.has_bitvec = false;
        self.reply.reused = false;
        self.reply.ended = true;
        self.reply.err = None;
        self.reply.code = 0;
        self.io.keep = usize::MAX;
        if self.last_cols.iter().any(|c| unsupported(c.info.ty)) {
            self.release_cursor();
            return Err(Error::Unsupported(
                "a column of a type the driver cannot read; convert it in the cursor's query",
            ));
        }
        Ok(RawRows { conn: self, done: false, count: 0, first: false })
    }

    fn bind_ctx(&self) -> BindCtx {
        BindCtx {
            charset: self.caps.charset,
            max_varchar: self.caps.max_varchar as u32,
            max_raw: if self.caps.max_varchar > 4000 { 32767 } else { 2000 },
            big_chunks: self.caps.big_chunks,
            ttc: self.caps.ttc,
            tz_local: self.caps.tz_local,
        }
    }

    // ---- requests ---------------------------------------------------------

    /// Starts a request, closing the cursors let go of first.
    #[inline]
    fn start_req(&mut self) {
        self.io.begin();
        if self.close.is_empty() {
            return;
        }
        let o = &mut self.io.wbuf;
        o.extend_from_slice(&[MSG_PIGGYBACK, FN_CLOSE_CURSORS, 0, 1]);
        put_ub(o, self.close.len() as u64);
        for &c in &self.close {
            put_ub(o, c as u64);
        }
        self.close.clear();
    }

    /// Forgets what the last reply said, before a request.
    #[inline]
    fn start_reply(&mut self) {
        let r = &mut self.reply;
        r.ended = false;
        r.stale = false;
        r.code = 0;
        r.rows = 0;
        r.cursor = 0;
        r.err = None;
        r.has_bitvec = false;
        self.io.start_reply();
    }

    /// Sends the request in the write buffer and starts its reply.
    #[inline]
    async fn send_req(&mut self) -> Result<()> {
        if let Err(e) = self.io.send().await {
            return Err(self.fatal(e));
        }
        self.start_reply();
        Ok(())
    }

    /// A function with no arguments: commit, rollback, ping, logoff.
    pub(crate) async fn simple(&mut self, func: u8) -> Result<()> {
        self.start_req();
        self.io.wbuf.extend_from_slice(&[MSG_FUNCTION, func, 0]);
        self.send_req().await?;
        self.drain().await?;
        self.reply_result().map(drop)
    }

    /// The error the reply ended with, or the rows it counted.
    #[inline]
    fn reply_result(&mut self) -> Result<u64> {
        match self.reply.err.take() {
            Some(e) => Err(Error::Db(e)),
            None => Ok(self.reply.rows),
        }
    }

    /// Writes the all-in-one call: parse, bind, execute, define, fetch.
    #[allow(clippy::too_many_arguments)]
    fn write_oall8(&mut self, op: u32, cursor: u32, sql: &str, kind: Kind, rows: u32, nbinds: usize, define: bool) {
        let ttc = self.caps.ttc;
        let parse = op & OP_PARSE != 0;
        let o = &mut self.io.wbuf;
        o.extend_from_slice(&[MSG_FUNCTION, FN_EXECUTE, 0]);
        put_ub(o, op as u64);
        put_ub(o, cursor as u64);
        o.push((cursor == 0) as u8);
        if parse {
            put_ub(o, sql.len() as u64);
            o.push(1);
        } else {
            o.extend_from_slice(&[0, 1]);
        }
        put_ub(o, 13);
        o.extend_from_slice(&[0, 0]);
        if op & OP_FETCH == 0 && op & OP_EXECUTE != 0 && parse && kind == Kind::Query {
            o.push(0);
            put_ub(o, self.prefetch as u64);
        } else {
            o.extend_from_slice(&[0, 0]);
        }
        put_ub(o, 0x3fff_ffff); // the longest LONG value fetched
        if nbinds > 0 && !define {
            o.push(1);
            put_ub(o, nbinds as u64);
        } else {
            o.extend_from_slice(&[0, 0]);
        }
        o.extend_from_slice(&[0, 0, 0, 0, 0]);
        let ncols = if define { self.columns().len() } else { 0 };
        let o = &mut self.io.wbuf;
        if define {
            o.push(1);
            put_ub(o, ncols as u64);
        } else {
            o.extend_from_slice(&[0, 0]);
        }
        if ttc >= 4 {
            o.extend_from_slice(&[0, 0, 1]);
        }
        if ttc >= 5 {
            o.extend_from_slice(&[0, 0, 0, 0, 0]);
        }
        if ttc >= 7 {
            o.extend_from_slice(&[0, 0, 0]);
        }
        if ttc >= 8 {
            o.extend_from_slice(&[0, 0, 0, 0, 0]);
        }
        if ttc >= 9 {
            o.extend_from_slice(&[0, 0]);
        }
        if parse {
            put_clr(o, sql.as_bytes(), self.caps.big_chunks);
        }
        let mut al8i4 = [0u64; 13];
        al8i4[0] = parse as u64;
        if kind == Kind::Query {
            if !parse {
                al8i4[1] = rows as u64;
            }
            al8i4[7] = 1;
        } else {
            al8i4[1] = self.iters as u64;
        }
        if op & OP_EXECUTE != 0 {
            al8i4[9] = 0x8000;
        }
        for v in al8i4 {
            put_ub(o, v);
        }
        if define {
            let (cols, o) = match self.src {
                Source::Last | Source::Out => (self.last_cols.as_slice(), &mut self.io.wbuf),
                Source::Stmt(slot) => {
                    (self.cache.info(slot).map(|i| i.columns.as_slice()).unwrap_or_default(), &mut self.io.wbuf)
                }
            };
            for col in cols {
                let typ = if col.define != 0 { col.define } else { col.info.ty };
                if typ == ty::JSON {
                    // Fetched inline, as LOBs are prefetched, up to 32 MiB.
                    o.extend_from_slice(&[typ, 3, 0, 0]);
                    put_ub(o, JSON_MAX as u64);
                    o.push(0);
                    put_ub(o, LOB_PREFETCH);
                    o.extend_from_slice(&[0, 0, 0, 0]);
                    put_ub(o, JSON_MAX as u64);
                    if ttc >= 8 {
                        o.push(0);
                    }
                    continue;
                }
                let long = matches!(col.info.ty, ty::CLOB | ty::BLOB | ty::LONG | ty::LONG_RAW);
                o.extend_from_slice(&[typ, 3, 0, 0]);
                put_ub(o, if long { 0x3fff_ffff } else { 0x7fff_ffff });
                o.push(0);
                put_ub(o, if matches!(col.info.ty, ty::CLOB | ty::BLOB) { col.cont_flag } else { 0 });
                o.push(0);
                put_ub(o, col.version as u64);
                put_ub(o, col.info.charset as u64);
                o.push(col.info.csfrm);
                o.push(0);
                if ttc >= 8 {
                    o.push(0);
                }
            }
        } else if nbinds > 0 {
            o.extend_from_slice(&self.meta);
        }
    }

    /// Writes the values of the binds: message 7, the `LONG` ones last.
    #[inline]
    fn write_values(&mut self, nbinds: usize) {
        if self.framed {
            self.io.wbuf.extend_from_slice(&self.vals);
        } else if nbinds > 0 {
            let o = &mut self.io.wbuf;
            o.push(MSG_ROW_DATA);
            o.extend_from_slice(&self.vals);
            o.extend_from_slice(&self.longs);
        }
    }

    /// Runs a statement: from its cache slot if it has one parsed with
    /// binds of the same types, else parsed. Returns once the reply has
    /// been read up to its first row or its end.
    pub(crate) async fn run<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Tok> {
        self.release_cursor();
        let n = params.count();
        self.meta.clear();
        self.vals.clear();
        self.longs.clear();
        self.reply.kinds.clear();
        self.reply.out_ready = false;
        self.drop_children();
        let ctx = self.bind_ctx();
        params.encode(&mut Binds {
            meta: &mut self.meta,
            kinds: &mut self.reply.kinds,
            vals: &mut self.vals,
            longs: &mut self.longs,
            ctx,
        })?;
        self.iters = 1;
        self.framed = false;
        self.want_batch_errors = false;
        self.defer_commit = false;
        self.run_encoded(sql, n).await
    }

    /// Runs a statement whose binds are encoded.
    async fn run_encoded(&mut self, sql: &str, n: usize) -> Result<Tok> {
        let kind = statement_kind(sql);
        let autocommit = self.tx_depth == 0 && matches!(kind, Kind::Dml | Kind::Plsql) && !self.defer_commit;
        let mut retried = false;
        let mut types_loaded = false;
        loop {
            self.reply.nbinds = n;
            self.reply.dirs.clear();
            let cacheable = self.cache.enabled() && kind != Kind::Other && !self.lob_query;
            let cached = if cacheable { self.cache.lookup(sql) } else { None };
            let reuse = match cached {
                Some(slot) => {
                    let info = self.cache.info(slot)?;
                    if info.cursor != 0 && *info.meta == *self.meta {
                        Some((slot, info.cursor, info.needs_define))
                    } else {
                        // Parsed for binds of other types: parse it again.
                        if let Some(c) = self.cache.remove(slot) {
                            self.close.push(c);
                        }
                        None
                    }
                }
                None => None,
            };
            self.spans.clear();
            self.reply.has_bitvec = false;
            self.io.keep = usize::MAX;
            let t = match reuse {
                Some((slot, cursor, needs_define)) => {
                    self.reply.reused = kind == Kind::Query;
                    self.src = Source::Stmt(slot);
                    self.cursor = cursor;
                    self.own_cursor = false;
                    self.needs_define = needs_define;
                    self.start_req();
                    if kind == Kind::Query && !needs_define {
                        let o = &mut self.io.wbuf;
                        o.extend_from_slice(&[MSG_FUNCTION, FN_REEXECUTE_AND_FETCH, 0]);
                        put_ub(o, cursor as u64);
                        put_ub(o, self.prefetch as u64);
                        put_ub(o, OP_EXECUTE as u64);
                        put_ub(o, 0);
                    } else if kind == Kind::Query {
                        let op = OP_EXECUTE | OP_NOT_PLSQL | if n > 0 { OP_BIND } else { 0 };
                        self.write_oall8(op, cursor, "", kind, 0, n, false);
                    } else if kind == Kind::Plsql && n > 0 {
                        // A block with binds runs through the full call,
                        // which carries their directions: a re-execution
                        // would take its OUT binds' buffers for input.
                        let mut op = OP_EXECUTE | OP_BIND | OP_PLSQL_BIND | OP_PLSQL;
                        if autocommit {
                            op |= OP_COMMIT;
                        }
                        self.write_oall8(op, cursor, "", kind, 0, n, false);
                    } else if self.want_batch_errors {
                        let mut op = OP_EXECUTE | OP_BIND | OP_NOT_PLSQL | OP_BATCH_ERRORS;
                        if autocommit {
                            op |= OP_COMMIT;
                        }
                        self.write_oall8(op, cursor, "", kind, 0, n, false);
                    } else {
                        let o = &mut self.io.wbuf;
                        o.extend_from_slice(&[MSG_FUNCTION, FN_REEXECUTE, 0]);
                        put_ub(o, cursor as u64);
                        put_ub(o, self.iters as u64);
                        put_ub(o, 0);
                        put_ub(o, autocommit as u64);
                    }
                    self.write_values(n);
                    self.send_req().await?;
                    let t = self.advance().await?;
                    self.reply.reused = false;
                    if self.reply.stale {
                        // Parsed again by the server, and its reply called
                        // off: run it afresh. The slot is gone, so this
                        // happens once.
                        self.reply.err = None;
                        if let Some(c) = self.cache.remove(slot) {
                            self.close.push(c);
                        }
                        continue;
                    }
                    if t == Tok::End && !retried && self.reply.err.as_ref().is_some_and(|e| stale_cursor(e.code)) {
                        retried = true;
                        if let Some(c) = self.cache.remove(slot) {
                            self.close.push(c);
                        }
                        continue;
                    }
                    t
                }
                None => {
                    let slot = if cacheable {
                        if let Some(c) = self.cache.evict() {
                            self.close.push(c);
                        }
                        Some(self.cache.insert(StmtInfo {
                            sql: sql.into(),
                            cursor: 0,
                            meta: self.meta.as_slice().into(),
                            columns: Vec::new(),
                            needs_define: false,
                        }))
                    } else {
                        None
                    };
                    self.reply.reused = false;
                    self.src = slot.map_or(Source::Last, Source::Stmt);
                    self.cursor = 0;
                    self.own_cursor = slot.is_none();
                    self.needs_define = false;
                    let mut op = OP_PARSE | OP_EXECUTE;
                    if n > 0 {
                        op |= OP_BIND;
                        if kind == Kind::Plsql {
                            op |= OP_PLSQL_BIND;
                        }
                    }
                    op |= if kind == Kind::Plsql { OP_PLSQL } else { OP_NOT_PLSQL };
                    if autocommit {
                        op |= OP_COMMIT;
                    }
                    if self.want_batch_errors {
                        op |= OP_BATCH_ERRORS;
                    }
                    self.start_req();
                    self.write_oall8(op, 0, sql, kind, 0, n, false);
                    self.write_values(n);
                    self.send_req().await?;
                    self.pending = slot;
                    self.parsing = true;
                    self.advance().await?
                }
            };
            if self.columns().iter().any(|c| c.info.ty == ty::OBJECT && c.object.is_none()) {
                let cols = match self.src {
                    Source::Last | Source::Out => &mut self.last_cols,
                    Source::Stmt(slot) => &mut self.cache.info_mut(slot)?.columns,
                };
                if !attach_types(cols, &self.types) {
                    // Types not yet described: the statement is put aside,
                    // they are looked up, and it runs again, its binds kept.
                    if types_loaded {
                        return Err(Error::Protocol("an object type the data dictionary did not describe"));
                    }
                    types_loaded = true;
                    let want: Vec<(String, String)> = cols
                        .iter()
                        .filter(|c| c.info.ty == ty::OBJECT && c.object.is_none())
                        .map(|c| (c.obj_schema.clone(), c.obj_name.clone()))
                        .collect();
                    self.drain().await?;
                    if let Source::Stmt(slot) = self.src {
                        if let Some(c) = self.cache.remove(slot) {
                            self.close.push(c);
                        }
                        self.src = Source::Last;
                    }
                    self.release_cursor();
                    let saved = Saved {
                        meta: std::mem::take(&mut self.meta),
                        vals: std::mem::take(&mut self.vals),
                        longs: std::mem::take(&mut self.longs),
                        kinds: std::mem::take(&mut self.reply.kinds),
                        iters: self.iters,
                        framed: self.framed,
                        batch_errors: self.want_batch_errors,
                        defer_commit: self.defer_commit,
                    };
                    let loaded = Box::pin(self.load_types(want)).await;
                    self.meta = saved.meta;
                    self.vals = saved.vals;
                    self.longs = saved.longs;
                    self.reply.kinds = saved.kinds;
                    self.iters = saved.iters;
                    self.framed = saved.framed;
                    self.want_batch_errors = saved.batch_errors;
                    self.defer_commit = saved.defer_commit;
                    loaded?;
                    continue;
                }
            }
            if let Some(col) = self.columns().iter().find(|c| unsupported(c.info.ty)) {
                let what = col.info.type_name();
                self.drain().await?;
                if let Source::Stmt(slot) = self.src {
                    if let Some(c) = self.cache.remove(slot) {
                        self.close.push(c);
                    }
                    self.src = Source::Last;
                }
                self.release_cursor();
                return Err(Error::Unsupported(match what {
                    "JSON" => "a JSON column; select it with JSON_SERIALIZE",
                    "VECTOR" => "a VECTOR column; select it with VECTOR_SERIALIZE",
                    "BFILE" => "a BFILE column",
                    "REF CURSOR" => "a cursor column",
                    _ => "an object or collection column",
                }));
            }
            return Ok(t);
        }
    }

    /// The object or collection type `name` (`SCHEMA.NAME`, or `NAME` in
    /// the current schema), described from the data dictionary once and
    /// kept.
    pub(crate) async fn object_type(&mut self, name: &str) -> Result<std::sync::Arc<crate::object::ObjectType>> {
        let (schema, name) = match name.split_once('.') {
            Some((s, n)) => (s.to_owned(), n.to_owned()),
            None => {
                let q = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual";
                let (s,): (String,) = self.query_opt(q, &()).await?.ok_or(Error::NoRows)?;
                (format!("\"{s}\""), name.to_owned())
            }
        };
        // Quoted names keep their case; others are upper case, as SQL takes them.
        let norm = |s: String| match s.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            Some(q) => q.to_owned(),
            None => s.to_ascii_uppercase(),
        };
        let (schema, name) = (norm(schema), norm(name));
        let find = |c: &Self| c.types.iter().find(|t| t.schema == schema && t.name == name).cloned();
        if let Some(t) = find(self) {
            return Ok(t);
        }
        Box::pin(self.load_types(vec![(schema.clone(), name.clone())])).await?;
        find(self).ok_or(Error::Unsupported("an object type the data dictionary does not show to this user"))
    }

    /// Describes object and collection types, and the types nested in
    /// them, from the data dictionary, and keeps them.
    async fn load_types(&mut self, mut want: Vec<(String, String)>) -> Result<()> {
        use crate::object::{AttrKind, Attribute, CollectionKind, ObjectType, builtin};
        const SQL: &str = "SELECT 0, coll_type, elem_type_owner, elem_type_name, elem_type_mod, 0 \
            FROM all_coll_types WHERE owner = :1 AND type_name = :2 \
            UNION ALL SELECT 1, attr_name, attr_type_owner, attr_type_name, attr_type_mod, attr_no \
            FROM all_type_attrs WHERE owner = :3 AND type_name = :4 ORDER BY 1, 6";
        type Rec = (i64, Option<String>, Option<String>, Option<String>, Option<String>, i64);
        struct Desc {
            schema: String,
            name: String,
            collection: Option<CollectionKind>,
            /// Name, then the type's owner, name and modifier.
            attrs: Vec<(String, Option<String>, String, Option<String>)>,
            oid: Vec<u8>,
            version: u32,
        }
        const OID_SQL: &str = "SELECT t.type_oid, NVL((SELECT MAX(v.version#) FROM all_type_versions v \
            WHERE v.owner = t.owner AND v.type_name = t.type_name), 1) FROM all_types t \
            WHERE t.owner = :1 AND t.type_name = :2";
        let known = |types: &[std::sync::Arc<ObjectType>], s: &str, n: &str| {
            types.iter().find(|t| t.schema == s && t.name == n).cloned()
        };
        let (cs, ncs) = (self.caps.charset, self.caps.ncharset);
        let mut found: Vec<Desc> = Vec::new();
        while let Some((schema, name)) = want.pop() {
            if known(&self.types, &schema, &name).is_some()
                || found.iter().any(|d| d.schema == schema && d.name == name)
            {
                continue;
            }
            if found.len() >= 1000 {
                return Err(Error::Protocol("more than 1000 object types nested in one another"));
            }
            let rows: Vec<Rec> = self.query_all(SQL, &(&*schema, &*name, &*schema, &*name)).await?;
            let Some(first) = rows.first() else {
                return Err(Error::Unsupported("an object type the data dictionary does not show to this user"));
            };
            let collection = (first.0 == 0).then(|| match first.1.as_deref() {
                Some("VARYING ARRAY") => CollectionKind::Varray,
                Some(k) if k.contains("INDEX") => CollectionKind::IndexBy,
                _ => CollectionKind::Table,
            });
            let mut attrs = Vec::with_capacity(rows.len());
            for (k, n, owner, tname, modifier, _) in rows {
                if (k == 0) != collection.is_some() {
                    continue;
                }
                let tname = tname.unwrap_or_default();
                if builtin(owner.as_deref(), &tname, modifier.as_deref(), cs, ncs).is_none() {
                    if let Some(o) = &owner {
                        want.push((o.clone(), tname.clone()));
                    }
                }
                let n = if collection.is_some() { String::new() } else { n.unwrap_or_default() };
                attrs.push((n, owner, tname, modifier));
            }
            let (oid, version) = match self.query_opt::<(Option<Vec<u8>>, i64), _>(OID_SQL, &(&*schema, &*name)).await?
            {
                Some((oid, v)) => (oid.unwrap_or_default(), u32::try_from(v).unwrap_or(1)),
                // A PL/SQL package's type: read, not bound.
                None => (Vec::new(), 0),
            };
            found.push(Desc { schema, name, collection, attrs, oid, version });
        }
        // Built from the innermost out: each once the types in it are.
        while !found.is_empty() {
            let before = found.len();
            let mut i = 0;
            while let Some(d) = found.get(i) {
                let ready = d.attrs.iter().all(|(_, o, t, m)| {
                    builtin(o.as_deref(), t, m.as_deref(), cs, ncs).is_some()
                        || known(&self.types, o.as_deref().unwrap_or_default(), t).is_some()
                });
                if !ready {
                    i += 1;
                    continue;
                }
                let d = found.swap_remove(i);
                let mut attrs = Vec::with_capacity(d.attrs.len());
                for (name, owner, type_name, modifier) in d.attrs {
                    let kind = match builtin(owner.as_deref(), &type_name, modifier.as_deref(), cs, ncs) {
                        Some(k) => k,
                        None => match known(&self.types, owner.as_deref().unwrap_or_default(), &type_name) {
                            Some(t) => AttrKind::Object(t),
                            None => AttrKind::Other,
                        },
                    };
                    attrs.push(Attribute { name, type_name, kind });
                }
                self.types.push(std::sync::Arc::new(ObjectType {
                    schema: d.schema,
                    name: d.name,
                    collection: d.collection,
                    attrs,
                    oid: d.oid,
                    version: d.version,
                }));
            }
            if found.len() == before {
                return Err(Error::Protocol("object types that contain one another"));
            }
        }
        Ok(())
    }

    /// Queues the statement's cursor to be closed if it is the
    /// connection's own (not cached).
    fn release_cursor(&mut self) {
        if self.own_cursor && self.cursor != 0 {
            self.close.push(self.cursor);
        }
        self.cursor = 0;
        self.own_cursor = false;
    }

    /// Whether the query's cursor has rows still to fetch.
    #[inline]
    fn more_rows(&self) -> bool {
        self.reply.ended && self.reply.err.is_none() && self.reply.code == 0 && self.cursor != 0
    }

    /// Asks for the next rows; the first fetch of a query with LOB or LONG
    /// columns defines them as plain values first.
    async fn fetch(&mut self) -> Result<()> {
        self.keep_last_row();
        self.start_req();
        if self.needs_define {
            self.needs_define = false;
            let cols = match self.src {
                Source::Last | Source::Out => &mut self.last_cols,
                Source::Stmt(slot) => {
                    // The cursor keeps its defines: later runs fetch with
                    // their execution.
                    let info = self.cache.info_mut(slot)?;
                    info.needs_define = false;
                    &mut info.columns
                }
            };
            let locators = self.lob_query;
            for col in cols.iter_mut() {
                col.define = match col.info.ty {
                    ty::CLOB | ty::BLOB if locators => col.info.ty,
                    ty::CLOB => ty::LONG_VARCHAR,
                    // The server writes a vector out as text, a JSON value
                    // as its OSON image, with the row.
                    ty::VECTOR => ty::LONG,
                    ty::JSON => ty::JSON,
                    ty::BLOB => ty::LONG_RAW,
                    t => t,
                };
            }
            let cursor = self.cursor;
            self.write_oall8(OP_DEFINE | OP_FETCH | OP_NOT_PLSQL, cursor, "", Kind::Query, self.prefetch, 0, true);
        } else {
            let o = &mut self.io.wbuf;
            o.extend_from_slice(&[MSG_FUNCTION, FN_FETCH, 0]);
            put_ub(o, self.cursor as u64);
            put_ub(o, self.prefetch as u64);
        }
        self.send_req().await
    }

    /// Before a new reply, keeps the last row's values somewhere a row of it
    /// that repeats them can find them.
    fn keep_last_row(&mut self) {
        if self.io.keep == usize::MAX && self.hold.is_empty() {
            return;
        }
        self.hold2.clear();
        for i in 0..self.spans.len() {
            let Some(&s) = self.spans.get(i) else { continue };
            if s.loc == Loc::Null {
                continue;
            }
            let v = value_of(&self.io.buf, self.io.moved, &self.arena, &self.text, &self.hold, &s);
            let start = self.hold2.len();
            self.hold2.extend_from_slice(v);
            if let Some(x) = self.spans.get_mut(i) {
                *x = Span { start, len: s.len, loc: Loc::Hold };
            }
        }
        std::mem::swap(&mut self.hold, &mut self.hold2);
        self.io.keep = usize::MAX;
    }

    // ---- the messages of a reply ------------------------------------------

    /// Reads messages up to the next row, which it places, or the end of the
    /// reply.
    pub(crate) async fn advance(&mut self) -> Result<Tok> {
        match self.advance_inner().await {
            Ok(t) => Ok(t),
            Err(e) => Err(self.fatal(e)),
        }
    }

    async fn advance_inner(&mut self) -> Result<Tok> {
        let big = self.caps.big_chunks;
        let max = self.max_value;
        while !self.reply.ended {
            let resets = self.io.resets;
            let caps = &self.caps;
            let reply = &mut self.reply;
            let cols: &mut Vec<Column> = match self.src {
                Source::Last | Source::Out => &mut self.last_cols,
                Source::Stmt(slot) => &mut self.cache.info_mut(slot)?.columns,
            };
            let ev = self.io.parse(big, |r| message(r, reply, caps, cols, max)).await?;
            if self.io.resets != resets {
                // A break dropped what had come of the reply.
                for s in &mut self.spans {
                    *s = Span::default();
                }
                self.hold.clear();
                self.reply.out_ready = false;
            }
            match ev {
                Ev::Row => {
                    self.place_row()?;
                    return Ok(Tok::Row);
                }
                Ev::End => {
                    self.reply.ended = true;
                    if self.reply.cursor != 0 {
                        self.cursor = self.reply.cursor;
                    }
                    if self.parsing {
                        self.parsed()?;
                    }
                    match self.reply.err.as_ref().map(|e| e.code) {
                        None => self.affected = self.reply.rows,
                        Some(code) if keeps_cursor(code) => {}
                        Some(_) => self.forget_cursor()?,
                    }
                }
                Ev::Out => {
                    let src = std::mem::replace(&mut self.src, Source::Out);
                    let r = self.place_row();
                    self.src = src;
                    r?;
                    self.reply.out_ready = true;
                }
                Ev::Flush => {
                    self.io.send_packet(PKT_DATA, &[0, 0, MSG_FLUSH_OUT_BINDS]).await?;
                }
                Ev::Stale => {
                    self.reply.reused = false;
                    self.io.cancel().await?;
                }
                Ev::Other => {}
            }
        }
        Ok(Tok::End)
    }

    /// Closes the cached statement's cursor with the next request; its next
    /// run parses it again.
    #[cold]
    fn forget_cursor(&mut self) -> Result<()> {
        if let Source::Stmt(slot) = self.src {
            let cursor = std::mem::take(&mut self.cache.info_mut(slot)?.cursor);
            if cursor != 0 {
                self.close.push(cursor);
            }
        }
        Ok(())
    }

    /// At the end of the reply to a statement's parse: its cursor is kept
    /// with the statement in the cache, or closed when done.
    #[cold]
    fn parsed(&mut self) -> Result<()> {
        self.parsing = false;
        let cursor = self.reply.cursor;
        self.needs_define = self.columns().iter().any(|c| needs_define(c.info.ty));
        if let Some(slot) = self.pending.take() {
            if cursor != 0 {
                let needs = self.needs_define;
                let info = self.cache.info_mut(slot)?;
                info.cursor = cursor;
                info.needs_define = needs;
            } else {
                // Not parsed, or no cursor to keep: nothing to cache.
                self.cache.remove(slot);
                self.src = Source::Last;
                self.own_cursor = true;
            }
        }
        Ok(())
    }

    /// Places the values of the row just parsed: repeated ones kept where
    /// they were, the rest found in the buffer, gathered or converted.
    fn place_row(&mut self) -> Result<()> {
        let ncols = self.reply.raws.len();
        if self.spans.len() != ncols {
            self.spans.clear();
            self.spans.resize(ncols, Span::default());
        }
        // Repeated values first, out of the buffers about to be reused.
        let repeats = self.reply.raws.iter().any(|r| matches!(r, Raw::Repeat));
        if repeats {
            self.hold2.clear();
            for i in 0..ncols {
                if !matches!(self.reply.raws.get(i), Some(Raw::Repeat)) {
                    continue;
                }
                let Some(&s) = self.spans.get(i) else { continue };
                if s.loc == Loc::Null {
                    continue;
                }
                let start = self.hold2.len();
                let v = value_of(&self.io.buf, self.io.moved, &self.arena, &self.text, &self.hold, &s);
                self.hold2.extend_from_slice(v);
                if let Some(x) = self.spans.get_mut(i) {
                    *x = Span { start, len: s.len, loc: Loc::Hold };
                }
            }
            std::mem::swap(&mut self.hold, &mut self.hold2);
        } else {
            self.hold.clear();
        }
        self.arena.clear();
        self.text.clear();
        let moved = self.io.moved;
        let big = self.caps.big_chunks;
        let ncharset = self.caps.ncharset;
        let cols = match self.src {
            Source::Last => self.last_cols.as_slice(),
            Source::Stmt(slot) => self.cache.info(slot).map(|i| i.columns.as_slice()).unwrap_or_default(),
            Source::Out => self.reply.out_cols.as_slice(),
        };
        for (i, raw) in self.reply.raws.iter().enumerate() {
            let (Some(span), Some(col)) = (self.spans.get_mut(i), cols.get(i)) else { break };
            let info = &col.info;
            let charset = if info.charset == 0 && info.csfrm == 2 { ncharset } else { info.charset };
            // A LOB locator is bytes, whatever the LOB's character set.
            let locator = matches!(info.ty, ty::CLOB | ty::BLOB) && col.define == info.ty;
            let convert = !locator && info.needs_conversion() && converted(charset);
            *span = match *raw {
                Raw::Repeat => continue,
                Raw::Null | Raw::Clr(Clr::Null) => Span::default(),
                Raw::Json(c) => {
                    let b: &[u8] = match c {
                        Clr::Null => {
                            *span = Span::default();
                            continue;
                        }
                        Clr::Bytes { start, len } => self.io.buf.get(start..start + len).unwrap_or_default(),
                        Clr::Chunked { start, len } => {
                            let s = self.arena.len();
                            gather(&self.io.buf, start, len, big, &mut self.arena)
                                .map_err(|_| Error::Protocol("a chunked value that does not parse twice"))?;
                            self.arena.get(s..).unwrap_or_default()
                        }
                    };
                    let t = self.text.len();
                    crate::oson::to_json(b, &mut self.text).map_err(Error::Protocol)?;
                    Span { start: t, len: (self.text.len() - t) as u32, loc: Loc::Text }
                }
                Raw::Cursor(k) => {
                    let start = self.text.len();
                    self.text.extend_from_slice(&k.to_le_bytes());
                    self.text.extend_from_slice(&self.epoch.to_le_bytes());
                    Span { start, len: 8, loc: Loc::Text }
                }
                Raw::Rowid([object, file, block, slot]) => {
                    let start = self.text.len();
                    rowid_text(object, file, block, slot, &mut self.text);
                    Span { start, len: 18, loc: Loc::Text }
                }
                Raw::Clr(Clr::Bytes { start, len }) => {
                    let b = self.io.buf.get(start..start + len).unwrap_or_default();
                    if convert {
                        let s = self.text.len();
                        if !decode_text(b, charset, &mut self.text) {
                            return Err(Error::Unsupported("a character set the driver does not read"));
                        }
                        Span { start: s, len: (self.text.len() - s) as u32, loc: Loc::Text }
                    } else if info.ty == ty::UROWID && b.first() == Some(&1) && b.len() >= 13 {
                        let be = |x: &[u8]| x.iter().fold(0u64, |v, &c| v << 8 | c as u64);
                        let s = self.text.len();
                        let part = |a: usize, z: usize| be(b.get(a..z).unwrap_or_default());
                        rowid_text(part(1, 5), part(5, 7), part(7, 11), part(11, 13), &mut self.text);
                        Span { start: s, len: 18, loc: Loc::Text }
                    } else {
                        Span { start: start.wrapping_add(moved), len: len as u32, loc: Loc::Buf }
                    }
                }
                Raw::Clr(Clr::Chunked { start, len }) => {
                    let s = self.arena.len();
                    gather(&self.io.buf, start, len, big, &mut self.arena)
                        .map_err(|_| Error::Protocol("a chunked value that does not parse twice"))?;
                    if convert {
                        let t = self.text.len();
                        let ok = decode_text(self.arena.get(s..).unwrap_or_default(), charset, &mut self.text);
                        if !ok {
                            return Err(Error::Unsupported("a character set the driver does not read"));
                        }
                        Span { start: t, len: (self.text.len() - t) as u32, loc: Loc::Text }
                    } else {
                        Span { start: s, len: (self.arena.len() - s) as u32, loc: Loc::Arena }
                    }
                }
            };
        }
        self.reply.has_bitvec = false;
        // The values in the buffer are this row's: keep them for the next.
        self.io.keep = self.io.mark;
        Ok(())
    }

    /// The row just placed.
    #[inline]
    pub(crate) fn row(&self) -> Row<'_> {
        Row {
            buf: self.io.buf.as_slice(),
            moved: self.io.moved,
            arena: &self.arena,
            text: &self.text,
            hold: &self.hold,
            spans: &self.spans,
            columns: self.columns(),
        }
    }

    /// Reads the rest of the reply, dropping rows.
    pub(crate) async fn drain(&mut self) -> Result<()> {
        while self.advance().await? != Tok::End {}
        Ok(())
    }

    // ---- what the public API runs -----------------------------------------

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
        self.check().await?;
        self.exec_raw(sql, params).await
    }

    /// Runs a statement to its end, with nothing owed before it.
    async fn exec_raw<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
        self.run(sql, params).await?;
        self.drain().await?;
        let r = self.reply_result();
        self.release_cursor();
        r
    }

    /// Runs a query and keeps the locator of the LOB in its first row's
    /// first column, for the LOB calls. `false` when there is no row or the
    /// LOB is NULL.
    pub(crate) async fn lob_open<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<bool> {
        self.check().await?;
        self.reply.lob_loc.clear();
        self.lob_query = true;
        let r = self.lob_find(sql, params).await;
        self.lob_query = false;
        r
    }

    async fn lob_find<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<bool> {
        let mut rows = self.query(sql, params).await?;
        let found = match rows.next().await? {
            Some(row) => {
                let ty = row.columns.first().map(|c| (c.info.ty, c.info.csfrm));
                match (ty, row.raw(0)) {
                    (Some(t @ (ty::CLOB | ty::BLOB, _)), Some(loc)) if !loc.is_empty() => Some((t, loc.len())),
                    (Some((ty::CLOB | ty::BLOB, _)), _) => None,
                    _ => {
                        rows.finish_reply().await?;
                        return Err(Error::Unsupported("the query's first column is not a CLOB, NCLOB or BLOB"));
                    }
                }
            }
            None => None,
        };
        if let Some((t, _)) = found {
            // The row is still in the buffers: copy its locator out.
            let conn = &mut *rows.conn;
            let span = conn.spans.first().copied().unwrap_or_default();
            let loc = value_of(&conn.io.buf, conn.io.moved, &conn.arena, &conn.text, &conn.hold, &span);
            conn.reply.lob_loc.clear();
            conn.reply.lob_loc.extend_from_slice(loc);
            conn.lob_ty = t;
        }
        rows.finish_reply().await?;
        Ok(found.is_some())
    }

    /// One LOB operation on the kept locator, with the amount it reports.
    async fn lob_call(&mut self, op: u32, offset: u64, amount: Option<u64>, data: Option<&[u8]>) -> Result<i64> {
        self.check().await?;
        if self.reply.lob_loc.is_empty() {
            return Err(Error::CursorGone);
        }
        self.start_req();
        let o = &mut self.io.wbuf;
        o.extend_from_slice(&[MSG_FUNCTION, FN_LOB_OP, 0]);
        o.push(1);
        put_ub(o, self.reply.lob_loc.len() as u64);
        o.push(0); // no destination locator
        put_ub(o, 0); // destination locator length
        put_ub(o, 0); // short source offset
        put_ub(o, 0); // short destination offset
        o.push(0); // no character set
        o.push(0); // no short amount
        o.push(0); // no NULL LOB
        put_ub(o, op as u64);
        o.push(0); // no SCN array
        o.push(0);
        put_ub(o, offset);
        put_ub(o, 0);
        o.push(amount.is_some() as u8);
        o.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        o.extend_from_slice(&self.reply.lob_loc);
        if let Some(d) = data {
            o.push(MSG_LOB_DATA);
            put_clr(o, d, self.caps.big_chunks);
        }
        if let Some(a) = amount {
            put_ub(o, a);
        }
        self.reply.lob_op = true;
        self.reply.lob_amount = amount.map(|a| a as i64);
        self.reply.lob_data.clear();
        let r = match self.send_req().await {
            Ok(()) => self.drain().await,
            Err(e) => Err(e),
        };
        self.reply.lob_op = false;
        r?;
        self.reply_result()?;
        Ok(self.reply.lob_amount.unwrap_or(0))
    }

    /// Whether the LOB's text travels as UTF-16: an NCLOB, or a CLOB of a
    /// database whose character set varies in width.
    fn lob_utf16(&self) -> bool {
        self.lob_ty.0 == ty::CLOB && (self.lob_ty.1 == 2 || self.reply.lob_loc.get(6).is_some_and(|&f| f & 0x80 != 0))
    }

    /// The LOB's length: bytes of a BLOB, characters of a CLOB.
    pub(crate) async fn lob_len(&mut self) -> Result<u64> {
        let n = self.lob_call(LOB_GET_LENGTH, 0, Some(0), None).await?;
        Ok(n.max(0) as u64)
    }

    /// The LOB's chunk size, which reads and writes are best a multiple of.
    pub(crate) async fn lob_chunk_size(&mut self) -> Result<u32> {
        let n = self.lob_call(LOB_GET_CHUNK_SIZE, 0, Some(0), None).await?;
        Ok(n.clamp(0, u32::MAX as i64) as u32)
    }

    /// Reads up to `amount` bytes (BLOB) or characters (CLOB) from
    /// `offset` (from 0), appending them to `out` (CLOB text as UTF-8).
    /// Returns how many were read: 0 at the end.
    pub(crate) async fn lob_read(&mut self, offset: u64, amount: u64, out: &mut Vec<u8>) -> Result<u64> {
        if amount == 0 {
            return Ok(0);
        }
        let n = self.lob_call(LOB_READ, offset.saturating_add(1), Some(amount), None).await?;
        let data = &self.reply.lob_data;
        if self.lob_ty.0 == ty::BLOB {
            out.extend_from_slice(data);
        } else if self.lob_utf16() {
            if !decode_text(data, CS_AL16UTF16, out) {
                return Err(Error::Protocol("LOB text that is not UTF-16"));
            }
        } else if converted(self.caps.charset) {
            if !decode_text(data, self.caps.charset, out) {
                return Err(Error::Unsupported("a character set the driver does not read"));
            }
        } else {
            out.extend_from_slice(data);
        }
        self.lob_let_go();
        Ok(n.max(0) as u64)
    }

    /// Writes `data` at `offset` (from 0): bytes to a BLOB, or text (UTF-8,
    /// converted as the LOB needs) to a CLOB, whose offset counts
    /// characters.
    pub(crate) async fn lob_write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if self.lob_ty.0 == ty::CLOB {
            let s = std::str::from_utf8(data).map_err(|_| Error::conversion(ty::CLOB, "&str", "not UTF-8"))?;
            let mut enc = std::mem::take(&mut self.reply.lob_data);
            enc.clear();
            if self.lob_utf16() {
                for u in s.encode_utf16() {
                    enc.extend_from_slice(&u.to_be_bytes());
                }
            } else if converted(self.caps.charset) {
                crate::types::encode_text(s, self.caps.charset, &mut enc);
            } else {
                enc.extend_from_slice(data);
            }
            let r = self.lob_call(LOB_WRITE, offset.saturating_add(1), None, Some(&enc)).await;
            if self.reply.lob_data.capacity() < enc.capacity() {
                enc.clear();
                self.reply.lob_data = enc;
            }
            self.lob_let_go();
            return r.map(drop);
        }
        self.lob_call(LOB_WRITE, offset.saturating_add(1), None, Some(data)).await.map(drop)
    }

    /// Lets go of a large read's or write's buffer, so an idle connection
    /// holds little.
    fn lob_let_go(&mut self) {
        if self.reply.lob_data.capacity() > BIG_VALS {
            self.reply.lob_data = Vec::new();
        }
    }

    /// Cuts the LOB to `len` bytes or characters.
    pub(crate) async fn lob_trim(&mut self, len: u64) -> Result<()> {
        self.lob_call(LOB_TRIM, 0, Some(len), None).await.map(drop)
    }

    /// Runs a DML statement or PL/SQL block once for each row of `rows`, as
    /// few requests as the rows' bind types allow (one when they all match).
    /// Returns the rows affected. With `batch_errors`, every row runs and
    /// those that failed are listed in `self.batch_errors`; without, the
    /// first failure ends the call, the rows before it applied.
    pub(crate) async fn execute_many<P: Params>(&mut self, sql: &str, rows: &[P], batch_errors: bool) -> Result<u64> {
        self.check().await?;
        self.nbatch_errors = 0;
        if statement_kind(sql) == Kind::Query {
            return Err(Error::Unsupported("execute_many runs DML or PL/SQL, not a query"));
        }
        let ctx = self.bind_ctx();
        let auto = self.tx_depth == 0;
        let mut total = 0u64;
        let mut start = 0;
        while start < rows.len() {
            self.release_cursor();
            self.meta.clear();
            self.vals.clear();
            self.reply.kinds.clear();
            self.reply.out_ready = false;
            self.drop_children();
            let n = rows.get(start).map_or(0, |r| r.count());
            let mut end = start;
            while let Some(row) = rows.get(end) {
                if row.count() != n {
                    return Err(Error::Config("every row of execute_many needs the same number of parameters"));
                }
                if end - start >= MAX_ITERS {
                    break;
                }
                let mark = self.vals.len();
                self.vals.push(MSG_ROW_DATA);
                self.longs.clear();
                let first = end == start;
                self.meta2.clear();
                row.encode(&mut Binds {
                    meta: if first { &mut self.meta } else { &mut self.meta2 },
                    kinds: &mut self.reply.kinds,
                    vals: &mut self.vals,
                    longs: &mut self.longs,
                    ctx,
                })?;
                self.reply.kinds.truncate(n);
                if !first && self.meta2 != self.meta {
                    // Other bind types: the rest go in a request of their own.
                    self.vals.truncate(mark);
                    break;
                }
                self.vals.extend_from_slice(&self.longs);
                end += 1;
            }
            self.iters = (end - start) as u32;
            self.framed = true;
            self.want_batch_errors = batch_errors;
            self.defer_commit = auto && end < rows.len();
            let ran = match self.run_encoded(sql, n).await {
                Ok(_) => self.drain().await,
                Err(e) => Err(e),
            };
            self.release_cursor();
            self.iters = 1;
            self.framed = false;
            self.want_batch_errors = false;
            self.defer_commit = false;
            if let Err(e) = ran {
                return Err(self.undo_many(auto, e).await);
            }
            let listed = self.reply.nbatch;
            let before = self.nbatch_errors;
            if batch_errors && listed > 0 {
                // The rows that failed, at their place among all the rows.
                for (off, code, msg) in self.reply.batch.iter().take(listed) {
                    let at = self.nbatch_errors;
                    if self.batch_errors.len() <= at {
                        self.batch_errors.push(crate::error::BatchError::default());
                    }
                    if let Some(b) = self.batch_errors.get_mut(at) {
                        b.row = start + *off as usize;
                        b.error.code = *code;
                        b.error.message.clone_from(msg);
                        b.error.position = 0;
                    }
                    self.nbatch_errors += 1;
                }
                self.reply.err = None;
                if let Some(list) = self.batch_errors.get_mut(before..self.nbatch_errors) {
                    list.sort_unstable_by_key(|b| b.row);
                }
            }
            if let Err(e) = self.reply_result() {
                return Err(self.undo_many(auto, e).await);
            }
            total += self.reply.rows;
            start = end;
            if auto && listed > 0 && start == rows.len() {
                // A request whose rows failed in part does not commit.
                self.simple(FN_COMMIT).await?;
            }
        }
        if self.vals.capacity() > BIG_VALS {
            self.vals = Vec::with_capacity(1024);
        }
        Ok(total)
    }

    /// Array DML outside a transaction is all or nothing: a failure rolls
    /// back the rows the rows before it changed.
    async fn undo_many(&mut self, auto: bool, e: Error) -> Error {
        if auto && !e.is_fatal() {
            if let Err(r) = self.simple(FN_ROLLBACK).await {
                if r.is_fatal() {
                    return r;
                }
            }
        }
        e
    }

    /// The rows the last `execute_many` with batch errors found errors in.
    pub(crate) fn batch_errors(&self) -> &[crate::error::BatchError] {
        self.batch_errors.get(..self.nbatch_errors).unwrap_or_default()
    }

    /// Runs a PL/SQL block and returns its OUT and IN OUT binds' values, in
    /// the order of the binds; a block with none gives an empty row.
    pub(crate) async fn call<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Row<'_>> {
        self.check().await?;
        self.exec_raw(sql, params).await?;
        let columns: &[Column] = if self.reply.out_ready { &self.reply.out_cols } else { &[] };
        Ok(Row {
            buf: self.io.buf.as_slice(),
            moved: self.io.moved,
            arena: &self.arena,
            text: &self.text,
            hold: &self.hold,
            spans: if self.reply.out_ready { &self.spans } else { &[] },
            columns,
        })
    }

    pub(crate) async fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<RawRows<'_, S>> {
        self.check().await?;
        let t = self.run(sql, params).await?;
        if t == Tok::End {
            if let Err(e) = self.reply_result() {
                self.release_cursor();
                return Err(e);
            }
        }
        Ok(RawRows { conn: self, done: false, count: 0, first: t == Tok::Row })
    }

    pub(crate) async fn query_opt<T: FromRow, P: Params + ?Sized>(
        &mut self,
        sql: &str,
        params: &P,
    ) -> Result<Option<T>> {
        let mut rows = self.query(sql, params).await?;
        let first = match rows.next().await? {
            Some(row) => Some(T::from_row(&row)),
            None => return Ok(None),
        };
        let more = rows.next().await?.is_some();
        rows.finish_reply().await?;
        if more {
            return Err(Error::TooManyRows);
        }
        first.transpose()
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut rows = self.query(sql, params).await?;
        let mut n = 0;
        while let Some(row) = rows.next().await? {
            match f(&row) {
                Ok(()) => n += 1,
                Err(e) => {
                    rows.finish_reply().await?;
                    return Err(e);
                }
            }
        }
        Ok(n)
    }

    pub(crate) async fn query_all<T: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<T>> {
        let mut out = Vec::new();
        let mut rows = self.query(sql, params).await?;
        while let Some(row) = rows.next().await? {
            match T::from_row(&row) {
                Ok(v) => out.push(v),
                Err(e) => {
                    rows.finish_reply().await?;
                    return Err(e);
                }
            }
        }
        Ok(out)
    }

    pub(crate) fn clear_statement_cache(&mut self) {
        self.cache.drain_cursors(&mut self.close);
        // The last statement's columns went with it.
        if matches!(self.src, Source::Stmt(_)) {
            self.src = Source::Last;
            self.last_cols.clear();
        }
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.check().await?;
        self.simple(FN_PING).await
    }

    /// Rolls back the transaction, or to a savepoint.
    pub(crate) async fn rollback_now(&mut self, depth: u32) -> Result<()> {
        if depth <= 1 {
            return self.simple(FN_ROLLBACK).await;
        }
        let sql = self.savepoint_sql("ROLLBACK TO SAVEPOINT ", depth);
        let r = self.exec_raw(&sql, &()).await;
        self.scratch = sql;
        r.map(drop)
    }

    /// `verb` and the savepoint's name, in the connection's reused string.
    pub(crate) fn savepoint_sql(&mut self, verb: &str, depth: u32) -> String {
        use std::fmt::Write;
        let mut sql = std::mem::take(&mut self.scratch);
        sql.clear();
        let _ = write!(sql, "{verb}dbio_sp_{depth}");
        sql
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        if !self.is_closed() && self.check().await.is_ok() {
            if self.drcp {
                // The session goes back to the pool, ended.
                let _ = self.drcp_release(DRCP_DEAUTHENTICATE).await;
            } else {
                let _ = self.simple(FN_LOGOFF).await;
            }
        }
        self.close_now();
        Ok(())
    }

    /// Hands a DRCP session back to the server's pool: the cursors it
    /// holds are closed first, since the next call may be given another
    /// session. The release is a one-way call, with no reply.
    pub(crate) async fn drcp_release(&mut self, mode: u32) -> Result<()> {
        self.check().await?;
        if !self.drcp {
            return Err(Error::Config("the connection is not to a DRCP pooled server"));
        }
        if self.tx_depth > 0 {
            return Err(Error::Config("a transaction is open"));
        }
        self.clear_statement_cache();
        if !self.close.is_empty() {
            self.simple(FN_PING).await?;
        }
        self.io.begin();
        let o = &mut self.io.wbuf;
        o.extend_from_slice(&[MSG_ONEWAY_FUNCTION, FN_SESSION_RELEASE, 0, 0, 0]);
        put_ub(o, u64::from(mode));
        if let Err(e) = self.io.send().await {
            return Err(self.fatal(e));
        }
        Ok(())
    }

    /// Ends the session without waiting: what `Drop` can do.
    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.io.shutdown();
    }

    /// What dropping unsettled work does without waiting: a rollback sent
    /// now if the socket takes it at once, its reply read before the next
    /// request; behind unread replies, it is sent then.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn rollback_later(&mut self, depth: u32) {
        self.tx_depth = depth - 1;
        if self.is_closed() {
            return;
        }
        if self.owed_rest || self.owed_replies > 0 || self.owed_rollback.is_some() || depth > 1 {
            self.owed_rollback = Some(self.owed_rollback.map_or(depth, |d| d.min(depth)));
            return;
        }
        self.start_req();
        self.io.wbuf.extend_from_slice(&[MSG_FUNCTION, FN_ROLLBACK, 0]);
        match dbio_core::transport::poll_once(self.io.send()) {
            Some(Ok(())) => self.owed_replies += 1,
            _ => self.close_now(),
        }
    }
}

/// Whether a column of the type is fetched as a `LONG` value, which a
/// define asks for.
fn needs_define(t: u8) -> bool {
    matches!(t, ty::CLOB | ty::BLOB | ty::LONG | ty::LONG_RAW | ty::VECTOR | ty::JSON)
}

/// Bind state put aside while object types are looked up.
struct Saved {
    meta: Vec<u8>,
    vals: Vec<u8>,
    longs: Vec<u8>,
    kinds: Vec<(u8, u8)>,
    iters: u32,
    framed: bool,
    batch_errors: bool,
    defer_commit: bool,
}

/// Gives object columns their types from those described; whether all
/// have one.
fn attach_types(cols: &mut [Column], types: &[std::sync::Arc<crate::object::ObjectType>]) -> bool {
    let mut all = true;
    for c in cols.iter_mut().filter(|c| c.info.ty == ty::OBJECT && c.object.is_none()) {
        c.object = types.iter().find(|t| t.schema == c.obj_schema && t.name == c.obj_name).cloned();
        all &= c.object.is_some();
    }
    all
}

fn unsupported(t: u8) -> bool {
    matches!(t, ty::BFILE | ty::CURSOR)
}

/// Whether text in `charset` is converted to UTF-8.
fn converted(charset: u16) -> bool {
    !matches!(charset, CS_AL32UTF8 | CS_UTF8 | 0)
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
        TlsError::Handshake(_) => Error::Auth("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}

/// Where a value the span points to lies.
fn value_of<'a>(buf: &'a [u8], moved: usize, arena: &'a [u8], text: &'a [u8], hold: &'a [u8], s: &Span) -> &'a [u8] {
    let len = s.len as usize;
    let (b, start) = match s.loc {
        Loc::Null => return &[],
        Loc::Buf => (buf, s.start.wrapping_sub(moved)),
        Loc::Arena => (arena, s.start),
        Loc::Text => (text, s.start),
        Loc::Hold => (hold, s.start),
    };
    b.get(start..start.saturating_add(len)).unwrap_or_default()
}

// ---- parsing messages ------------------------------------------------------------

/// Parses one message of a statement's reply.
fn message(r: &mut Rd<'_>, st: &mut Reply, caps: &Caps, cols: &mut Vec<Column>, max: usize) -> Parse<Ev> {
    let t = r.u8()?;
    if st.lob_op {
        match t {
            MSG_LOB_DATA => {
                let c = r.clr(max)?;
                st.lob_data.clear();
                match c {
                    Clr::Null => {}
                    Clr::Bytes { start, len } => {
                        st.lob_data.extend_from_slice(r.b.get(start..start + len).unwrap_or_default())
                    }
                    Clr::Chunked { start, len } => gather(r.b, start, len, r.big_chunks, &mut st.lob_data)?,
                }
                return Ok(Ev::Other);
            }
            MSG_PARAMETER => {
                // The locator, as long as the one sent, then the amount.
                let n = st.lob_loc.len();
                let loc = r.take(n)?;
                let amount = if st.lob_amount.is_some() { Some(r.sb()?) } else { None };
                st.lob_loc.copy_from_slice(loc);
                st.lob_amount = amount;
                return Ok(Ev::Other);
            }
            _ => {}
        }
    }
    match t {
        MSG_DESCRIBE => {
            let mut changed = false;
            let d = describe(r, cols, caps, &mut changed);
            // Kept though the message is cut short: the columns it told
            // are no longer there to compare when it is read again.
            st.stale |= changed && st.reused;
            d?;
            Ok(if st.stale && st.reused { Ev::Stale } else { Ev::Other })
        }
        MSG_ROW_HEADER => {
            row_header(r, st)?;
            Ok(Ev::Other)
        }
        MSG_BIT_VECTOR => {
            r.sb()?;
            let n = cols.len().div_ceil(8);
            let b = r.take(n)?;
            st.bitvec.clear();
            st.bitvec.extend_from_slice(b);
            st.has_bitvec = true;
            Ok(Ev::Other)
        }
        MSG_ROW_DATA => {
            if !st.dirs.is_empty() && cols.is_empty() {
                out_binds(r, st, caps, max)?;
                Ok(Ev::Out)
            } else {
                row(r, st, cols, max)?;
                Ok(Ev::Row)
            }
        }
        MSG_IO_VECTOR => {
            row_header(r, st)?;
            st.dirs.clear();
            for _ in 0..st.nbinds {
                st.dirs.push(r.u8()?);
            }
            Ok(Ev::Other)
        }
        MSG_FLUSH_OUT_BINDS => Ok(Ev::Flush),
        MSG_IMPLICIT_RESULTSET => {
            implicit(r, st, caps)?;
            Ok(Ev::Other)
        }
        _ => {
            r.p -= 1;
            common(r, st, caps)
        }
    }
}

/// The messages any reply can hold: the end of the call, warnings, what
/// the server piggybacks, return parameters.
fn common(r: &mut Rd<'_>, st: &mut Reply, caps: &Caps) -> Parse<Ev> {
    let t = r.u8()?;
    match t {
        MSG_ERROR => {
            summary(r, st, caps)?;
            Ok(Ev::End)
        }
        MSG_STATUS => {
            if caps.eos {
                r.sb()?;
            }
            if caps.fsap {
                r.sb()?;
            }
            Ok(Ev::End)
        }
        MSG_WARNING => {
            let code = r.sb()?;
            let n = r.sb()?;
            r.sb()?;
            if code != 0 && n > 0 {
                r.skip_clr()?;
            }
            Ok(Ev::Other)
        }
        MSG_PARAMETER => {
            return_params(r, caps)?;
            Ok(Ev::Other)
        }
        MSG_SERVER_SIDE_PIGGYBACK => {
            piggyback(r)?;
            Ok(Ev::Other)
        }
        _ => Err(Stop::Bad("an unexpected message in a reply")),
    }
}

/// Message 4: the call's status, and its error if it failed.
fn summary(r: &mut Rd<'_>, st: &mut Reply, caps: &Caps) -> Parse<()> {
    if caps.eos {
        r.sb()?;
    }
    if caps.ttc >= 3 && caps.fsap {
        r.sb()?;
    }
    st.nbatch = 0;
    let rows = r.sb()?;
    let mut code = r.sb()?;
    r.sb()?; // the array element with an error
    r.sb()?; // its error
    let cursor = r.sb()?;
    let position = r.sb()?;
    r.u8()?; // SQL type
    r.u8()?; // fatal
    if caps.ttc >= 4 {
        r.sb()?; // flags
        r.sb()?; // user cursor options
    } else {
        r.u8()?;
        r.u8()?;
    }
    r.u8()?; // UPI parameter
    r.u8()?; // warning flags
    r.sb()?; // rowid: relative block address,
    r.sb()?; // partition,
    r.u8()?; // table,
    r.sb()?; // block,
    r.sb()?; // slot
    r.sb()?; // OS error
    r.u8()?; // statement number
    r.u8()?; // call number
    r.sb()?; // padding
    r.sb()?; // successful iterations
    r.skip_dlc()?; // the logical rowid
    let mut rows = rows;
    let mut batch: Option<(i64, &[u8])> = None;
    if caps.ttc < 7 {
        for _ in 0..3 {
            r.skip_dlc()?;
        }
    } else {
        // Batch errors: codes, row offsets, messages.
        // Each list's values; `field` 1 is a row's code, 0 its offset.
        let chunked_ints = |r: &mut Rd<'_>,
                            n: usize,
                            first: &mut Option<i64>,
                            list: &mut Vec<(u32, u32, String)>,
                            field: u8|
         -> Parse<()> {
            let mark = r.u8()?;
            for i in 0..n {
                if mark == 0xfe {
                    if caps.big_chunks {
                        r.sb()?;
                    } else {
                        r.u8()?;
                    }
                }
                let v = r.sb()?;
                if i == 0 {
                    *first = Some(v);
                }
                if list.len() <= i {
                    list.push((0, 0, String::new()));
                }
                if let Some(e) = list.get_mut(i) {
                    let v = v.clamp(0, u32::MAX as i64) as u32;
                    if field == 1 {
                        *e = (0, v, std::mem::take(&mut e.2));
                    } else {
                        e.0 = v;
                    }
                }
            }
            if mark == 0xfe {
                r.u8()?;
            }
            Ok(())
        };
        let mut first_code = None;
        let n = r.count(1 << 16)?;
        if n > 0 {
            chunked_ints(r, n, &mut first_code, &mut st.batch, 1)?;
        }
        let nb = n;
        let n = r.count(1 << 16)?;
        if n > 0 {
            chunked_ints(r, n, &mut None, &mut st.batch, 0)?;
        }
        let n = r.count(1 << 16)?;
        if n > 0 {
            r.u8()?;
            for i in 0..n {
                r.sb()?;
                let m = r.clr_slice(1 << 20)?;
                if i == 0 {
                    batch = Some((first_code.unwrap_or(0), m));
                }
                if let Some(e) = st.batch.get_mut(i) {
                    let m = std::str::from_utf8(m).unwrap_or("").trim_end();
                    if e.2 != m {
                        e.2.clear();
                        e.2.push_str(m);
                    }
                }
                r.skip(2)?;
            }
        }
        st.nbatch = nb;
        code = r.sb()?;
        rows = r.sb()?;
    }
    let mut message: &[u8] = &[];
    if code != 0 {
        message = r.clr_slice(1 << 20)?;
    }
    if code == 24381 {
        if let Some((c, m)) = batch {
            code = c;
            message = m;
        }
    }
    st.rows = rows.max(0) as u64;
    st.code = code.clamp(0, u32::MAX as i64) as u32;
    st.cursor = cursor.clamp(0, u32::MAX as i64) as u32;
    st.err = (st.code != 0 && st.code != 1403).then(|| {
        Box::new(DbError {
            code: st.code,
            message: String::from_utf8_lossy(message).trim_end().to_string(),
            position: position.clamp(0, u32::MAX as i64) as u32,
        })
    });
    Ok(())
}

/// Message 23: what the server piggybacks on a reply.
fn piggyback(r: &mut Rd<'_>) -> Parse<()> {
    match r.u8()? {
        0 => r.u8().map(drop),
        2 => {
            let n = r.count(1 << 20)?;
            r.u8()?;
            r.skip(n)
        }
        4 => {
            r.sb()?;
            r.u8()?;
            let n = r.count(1 << 16)?;
            for _ in 0..n {
                r.key_val()?;
            }
            r.sb()?;
            r.sb()?;
            r.sb().map(drop)
        }
        5 => {
            r.sb()?;
            r.u8()?;
            let n = r.count(1 << 16)?;
            r.u8()?;
            for _ in 0..n {
                r.key_val()?;
            }
            r.sb().map(drop)
        }
        7 => {
            r.sb()?;
            r.skip_clr()
        }
        8 => {
            r.sb()?;
            r.u8()?;
            r.sb()?;
            r.sb()?;
            r.u8()?;
            r.skip_dlc()
        }
        9 => {
            r.sb()?;
            r.u8().map(drop)
        }
        _ => Err(Stop::Bad("unknown server information")),
    }
}

/// Message 8 of a statement's reply, which the driver has no use for.
fn return_params(r: &mut Rd<'_>, caps: &Caps) -> Parse<()> {
    let n = r.count(1 << 16)?;
    for _ in 0..n {
        r.sb()?;
    }
    r.sb()?;
    let n = r.count(1 << 16)?;
    for _ in 0..n {
        r.key_val()?;
    }
    if caps.ttc >= 4 {
        let n = r.count(1 << 20)?;
        r.skip(n)?;
    }
    Ok(())
}

/// The child cursor at `i` of the reply's list, added if new.
fn child_at(st: &mut Reply, i: usize) -> Parse<&mut Child> {
    while st.children.len() <= i {
        st.children.push(Child::default());
    }
    st.children.get_mut(i).ok_or(Stop::Bad("child cursor out of range"))
}

/// Message 27: the result sets a PL/SQL block returned with
/// `DBMS_SQL.RETURN_RESULT`.
fn implicit(r: &mut Rd<'_>, st: &mut Reply, caps: &Caps) -> Parse<()> {
    let n = r.count(1 << 16)?;
    let base = st.nchildren;
    for i in 0..n {
        let k = r.u8()? as usize;
        r.skip(k)?;
        let child = child_at(st, base + i)?;
        describe_body(r, &mut child.cols, caps, &mut false)?;
        child.cursor = r.ub()?.min(u32::MAX as u64) as u32;
    }
    // Counted only once all are read: a message cut short is read again.
    st.nchildren = base + n;
    st.implicit = (base, n);
    Ok(())
}

/// Message 16: the columns of a query. `changed` as [`describe_body`] sets
/// it.
fn describe(r: &mut Rd<'_>, cols: &mut Vec<Column>, caps: &Caps, changed: &mut bool) -> Parse<()> {
    let n = r.u8()? as usize;
    r.skip(n)?;
    describe_body(r, cols, caps, changed)
}

/// The columns of a query, as they also come for a cursor a statement
/// opened. Sets `changed` if rows cannot be read by the new description of
/// a cursor that `cols` described before.
///
/// A server that parses a cached statement again (its table changed, or it
/// aged out of the shared pool) sends the rows with the new description,
/// each value in a form that depends on the old and the new type and on how
/// the column was defined: a `BLOB` defined as `LONG RAW` comes with no
/// value at all, a `CLOB` that was a `VARCHAR2` as a `LONG`. Only columns
/// of the same types, none of them defined, come as they are described.
fn describe_body(r: &mut Rd<'_>, cols: &mut Vec<Column>, caps: &Caps, changed: &mut bool) -> Parse<()> {
    r.sb()?; // the longest row
    let count = r.count(1000)?;
    if count > 0 {
        r.u8()?;
    }
    // Columns are reused, names and all, so that describing the same
    // columns again allocates nothing.
    *changed |= cols.len() != count;
    if cols.len() > count {
        cols.truncate(count);
    }
    for i in 0..count {
        if cols.len() <= i {
            cols.push(Column::default());
        }
        let Some(col) = cols.get_mut(i) else { return Err(Stop::Bad("column out of range")) };
        let (old, define) = (col.info.ty, col.define);
        column(r, col, caps)?;
        *changed |= col.info.ty != old || define != 0 || needs_define(old);
    }
    r.skip_dlc()?;
    if caps.ttc >= 3 {
        r.sb()?;
        r.sb()?;
    }
    if caps.ttc >= 4 {
        r.sb()?;
        r.sb()?;
    }
    if caps.ttc >= 5 {
        r.skip_dlc()?;
    }
    Ok(())
}

fn column(r: &mut Rd<'_>, col: &mut Column, caps: &Caps) -> Parse<()> {
    let typ = r.u8()?;
    r.u8()?; // flags
    let precision = r.u8()?;
    let scale = match typ {
        ty::NUMBER
        | ty::TIMESTAMP
        | ty::TIMESTAMP_TZ
        | ty::INTERVAL_DS
        | ty::TIMESTAMP_LTZ
        | ty::VECTOR
        | 187
        | 188
        | 190
        | 232 => r.sb()?,
        _ => r.u8()? as i64,
    };
    let size = r.sb()?;
    r.sb()?; // array length
    let cont_flag = r.sb()?;
    r.skip_dlc()?; // the type's OID
    let version = r.sb()?;
    let charset = r.sb()?;
    let csfrm = r.u8()?;
    let char_len = r.sb()?;
    if caps.ttc >= 8 {
        r.sb()?; // collation
    }
    let nullable = r.u8()? > 0;
    r.u8()?; // the name's length in 7-bit
    let name = r.dlc(1 << 16)?;
    if typ == ty::OBJECT {
        // The type's owner and name: the description kept when they match.
        let schema = r.dlc(1 << 10)?;
        let tname = r.dlc(1 << 10)?;
        if col.obj_schema.as_bytes() != schema || col.obj_name.as_bytes() != tname {
            col.obj_schema.clear();
            col.obj_schema.push_str(&String::from_utf8_lossy(schema));
            col.obj_name.clear();
            col.obj_name.push_str(&String::from_utf8_lossy(tname));
            col.object = None;
        }
    } else {
        r.skip_dlc()?; // schema
        r.skip_dlc()?; // type name
        col.object = None;
    }
    if caps.ttc >= 3 {
        r.sb()?; // position
    }
    if caps.ttc >= 6 {
        r.sb()?; // UDS flags
    }
    if caps.ttc >= 17 {
        r.skip_dlc()?;
        r.skip_dlc()?;
    }
    let charset = match (charset, csfrm) {
        (0, 1) => caps.charset,
        (0, 2) => caps.ncharset,
        (c, _) => c.clamp(0, u16::MAX as i64) as u16,
    };
    col.info = TypeInfo {
        ty: typ,
        csfrm,
        charset,
        precision,
        scale: scale.clamp(i8::MIN as i64, i8::MAX as i64) as i8,
        size: size.clamp(0, u32::MAX as i64) as u32,
    };
    col.nullable = nullable;
    col.cont_flag = cont_flag.max(0) as u64;
    col.version = version.clamp(0, u32::MAX as i64) as u32;
    col.char_len = char_len.clamp(0, u32::MAX as i64) as u32;
    col.define = 0;
    // The name, in the database character set; reused if unchanged.
    if !matches!(caps.charset, CS_AL32UTF8 | CS_UTF8) {
        let mut tmp = Vec::new();
        if decode_text(name, caps.charset, &mut tmp) {
            let s = String::from_utf8_lossy(&tmp);
            if col.name != s {
                col.name.clear();
                col.name.push_str(&s);
            }
            return Ok(());
        }
    }
    if col.name.as_bytes() != name {
        col.name.clear();
        col.name.push_str(&String::from_utf8_lossy(name));
    }
    Ok(())
}

/// Message 6, which may carry the bit vector of the next row.
fn row_header(r: &mut Rd<'_>, st: &mut Reply) -> Parse<()> {
    r.u8()?;
    for _ in 0..4 {
        r.sb()?;
    }
    let bv = r.dlc(1 << 16)?;
    if !bv.is_empty() {
        st.bitvec.clear();
        st.bitvec.extend_from_slice(bv);
        st.has_bitvec = true;
    }
    r.skip_dlc()
}

/// Message 7: one row, its values located, not yet placed.
fn row(r: &mut Rd<'_>, st: &mut Reply, cols: &[Column], max: usize) -> Parse<()> {
    st.raws.clear();
    for (i, col) in cols.iter().enumerate() {
        if st.has_bitvec && st.bitvec.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) == 0) {
            st.raws.push(Raw::Repeat);
            continue;
        }
        let raw = match col.info.ty {
            ty::ROWID if col.define == 0 || col.define == ty::ROWID => {
                if r.u8()? == 0 {
                    Raw::Null
                } else {
                    let object = r.ub()?;
                    let file = r.ub()?;
                    let _ = r.u8()?;
                    let block = r.ub()?;
                    let slot = r.ub()?;
                    if object == 0 && file == 0 && block == 0 && slot == 0 {
                        Raw::Null
                    } else {
                        Raw::Rowid([object, file, block, slot])
                    }
                }
            }
            ty::CLOB | ty::BLOB if col.define == col.info.ty => {
                // A locator: its length, size, chunk size, then itself.
                if r.ub()? == 0 { Raw::Null } else { Raw::Clr(r.clr(max)?) }
            }
            ty::JSON if col.define == ty::JSON => {
                // Its length, then (if any) its size, chunk size, OSON
                // image and locator.
                if r.ub()? == 0 {
                    Raw::Null
                } else {
                    r.ub()?;
                    r.ub()?;
                    let c = r.clr(max)?;
                    r.skip_clr()?;
                    Raw::Json(c)
                }
            }
            ty::CLOB | ty::BLOB | ty::BFILE | ty::JSON | ty::VECTOR if col.define == 0 => {
                // A locator, of a column not defined.
                if r.ub()? > 0 {
                    r.skip_clr()?;
                }
                Raw::Null
            }
            ty::OBJECT => {
                // The type's and the object's OIDs, a snapshot, the image's
                // version, its length and flags, then the image.
                for _ in 0..3 {
                    if r.ub()? > 0 {
                        r.skip_clr()?;
                    }
                }
                r.ub()?;
                let len = r.ub()?;
                r.ub()?;
                if len == 0 { Raw::Null } else { Raw::Clr(r.clr(max)?) }
            }
            ty::VARCHAR | ty::CHAR if col.char_len == 0 && col.define == 0 => Raw::Null,
            ty::RAW if col.info.size == 0 && col.define == 0 => Raw::Null,
            _ => Raw::Clr(r.clr(max)?),
        };
        st.raws.push(raw);
        if matches!(col.define, ty::LONG_VARCHAR | ty::LONG_RAW | ty::LONG | ty::LONG_VARRAW) {
            r.sb()?;
            r.sb()?;
        }
    }
    Ok(())
}

/// The values of a PL/SQL block's OUT and IN OUT binds, read as a row whose
/// columns are those binds, typed as they were sent.
fn out_binds(r: &mut Rd<'_>, st: &mut Reply, caps: &Caps, max: usize) -> Parse<()> {
    let mut cols = std::mem::take(&mut st.out_cols);
    let mut n = 0;
    for (i, &d) in st.dirs.iter().enumerate() {
        if d == 32 {
            continue;
        }
        let (typ, text) = st.kinds.get(i).copied().unwrap_or((ty::VARCHAR, 1));
        if cols.len() <= n {
            cols.push(Column::default());
        }
        if let Some(c) = cols.get_mut(n) {
            c.info = TypeInfo {
                ty: typ,
                csfrm: text,
                charset: if text != 0 { caps.charset } else { 0 },
                ..TypeInfo::default()
            };
            c.info.size = 32767;
            c.char_len = 32767;
            c.define = 0;
            c.nullable = true;
        }
        n += 1;
    }
    cols.truncate(n);
    st.out_cols = cols;
    st.has_bitvec = false;
    st.raws.clear();
    let base = st.nchildren;
    let mut opened = 0;
    for i in 0..n {
        // Each value, then its actual length, which a value that fits
        // leaves at 0.
        let cursor = st.out_cols.get(i).is_some_and(|c| c.info.ty == ty::CURSOR);
        if cursor {
            r.u8()?;
            let k = base + opened;
            let child = child_at(st, k)?;
            describe_body(r, &mut child.cols, caps, &mut false)?;
            child.cursor = r.ub()?.min(u32::MAX as u64) as u32;
            let open = child.cursor != 0;
            st.raws.push(if open { Raw::Cursor(k as u32) } else { Raw::Null });
            opened += 1;
        } else {
            st.raws.push(Raw::Clr(r.clr(max)?));
        }
        r.sb()?;
    }
    // Counted only once all are read: a message cut short is read again.
    st.nchildren = base + opened;
    Ok(())
}

/// The rows of a query over any transport, read as they are asked for and
/// fetched as they run out.
pub(crate) struct RawRows<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    /// The result's rows are all read.
    pub(crate) done: bool,
    count: u64,
    /// The first row was read by `run` and is waiting to be returned.
    first: bool,
}

impl<'c, S: Connect> RawRows<'c, S> {
    #[inline]
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        if std::mem::take(&mut self.first) {
            self.count += 1;
            return Ok(Some(self.conn.row()));
        }
        loop {
            if self.done {
                return Ok(None);
            }
            if self.conn.reply.ended {
                if self.conn.more_rows() {
                    if let Err(e) = self.conn.fetch().await {
                        self.done = true;
                        return Err(e);
                    }
                } else {
                    self.done = true;
                    self.conn.release_cursor();
                    return self.conn.reply_result().map(|_| None);
                }
            }
            match self.conn.advance().await {
                Ok(Tok::Row) => {
                    self.count += 1;
                    return Ok(Some(self.conn.row()));
                }
                Ok(Tok::End) => {}
                Err(e) => {
                    self.done = true;
                    return Err(e);
                }
            }
        }
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.conn.columns()
    }

    /// Reads to the end, returning how many rows there were.
    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.count)
    }

    /// Stops reading: the rest of the reply under way is read, the rows not
    /// yet fetched are left with the cursor.
    pub(crate) async fn finish_reply(&mut self) -> Result<()> {
        self.first = false;
        if !self.done {
            self.done = true;
            if !self.conn.reply.ended {
                self.conn.drain().await?;
            }
            self.conn.release_cursor();
        }
        Ok(())
    }

    /// Reads the rest, ignoring errors other than the connection's own.
    pub(crate) async fn drain(&mut self) {
        let _ = self.finish_reply().await;
    }

    /// What dropping unread rows does without waiting: the rest of the
    /// reply is read before the connection's next request.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if !self.done && !self.conn.is_closed() {
            self.done = true;
            if self.conn.reply.ended {
                self.conn.release_cursor();
            } else {
                self.conn.owed_rest = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds() {
        for (sql, want) in [
            ("SELECT 1 FROM DUAL", Kind::Query),
            ("  (select 1 from dual)", Kind::Query),
            ("-- hi\nWITH x AS (SELECT 1 FROM dual) SELECT * FROM x", Kind::Query),
            ("/* c */ insert into t values (1)", Kind::Dml),
            ("UPDATE t SET a = 1", Kind::Dml),
            ("merge into t using s on (1=1)", Kind::Dml),
            ("BEGIN NULL; END;", Kind::Plsql),
            ("declare x number; begin null; end;", Kind::Plsql),
            ("CREATE TABLE t (a NUMBER)", Kind::Other),
            ("-- only a comment", Kind::Other),
            ("", Kind::Other),
        ] {
            assert_eq!(statement_kind(sql), want, "{sql}");
        }
    }
}
