//! The connection: the hello, queries and their replies, and inserts.

use crate::column::Column;
use crate::config::{Config, Tls};
use crate::error::{DbError, Error, Result};
use crate::io::{BUF_KEEP, Io};
use crate::proto::*;
use crate::query::{ExternalTable, MAX_LOGS, Progress, ServerLog};
use crate::row::{Binder, FromRow, InsertRow, Params, Row, RowWriter};
use crate::types::{EncCol, ParamOut};
use dbio_core::connect::Connect;
use dbio_core::transport::Transport;

/// The columns of a block and where its bytes lie.
#[derive(Default)]
pub(crate) struct Block {
    /// The columns; those past `n` are kept for their decoders, which a
    /// later result of the same types reuses.
    pub(crate) cols: Vec<Column>,
    pub(crate) n: usize,
    pub(crate) rows: usize,
    /// Where the block's bytes start in the read buffer, and how many.
    pub(crate) start: usize,
    pub(crate) len: usize,
}

impl Block {
    pub(crate) fn columns(&self) -> &[Column] {
        self.cols.get(..self.n).unwrap_or_default()
    }
}

/// What the server said of itself in its hello.
#[derive(Clone, Debug, Default)]
pub(crate) struct Server {
    pub(crate) name: String,
    pub(crate) major: u64,
    pub(crate) minor: u64,
    pub(crate) patch: u64,
    pub(crate) timezone: String,
    pub(crate) display_name: String,
}

pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    pub(crate) result: Block,
    /// Blocks no caller reads: profile events, logs, totals.
    aside: Block,
    /// An insert's columns.
    enc: Vec<EncCol>,
    enc_n: usize,
    snap: Vec<(usize, usize)>,
    insert_rows: usize,
    insert_total: u64,
    insert_block_rows: usize,
    /// An insert's statement, ended with VALUES.
    insert_sql: String,
    revision: u64,
    pub(crate) server: Server,
    /// What every Query packet carries, encoded once.
    client_info: Vec<u8>,
    settings: Vec<u8>,
    insert_settings: Vec<u8>,
    postamble: Vec<u8>,
    /// The Data packet of an empty block, which ends the external tables
    /// after a query and the data of an insert.
    empty_block: Vec<u8>,
    // Parameters, bound into the SQL and the parameters section.
    sql: Vec<u8>,
    params: Vec<u8>,
    scratch: ParamOut,
    compress: bool,
    max_block: usize,
    pub(crate) broken: bool,
    /// A reply is being read, or an insert is open.
    pub(crate) open: bool,
    /// Rows dropped unread, whose reply is read before the next request.
    pub(crate) owed_rest: bool,
    /// The server described the insert's table: it waits for data.
    table_columns: bool,
    written: u64,
    inserted: u64,
    affected: u64,
    /// The running query's progress, added up.
    progress: Progress,
    /// The id the next query is sent with; empty for one of the server's.
    query_id: String,
    /// The query's log lines: the first `logs_n` are this query's, the
    /// rest kept for their buffers.
    logs: Vec<ServerLog>,
    logs_n: usize,
    logs_dropped: u64,
    /// External tables for the next query: names and blocks one after
    /// another, and where each ends.
    ext: Vec<u8>,
    ext_parts: Vec<(usize, usize)>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("server", &self.server.display_name)
            .field("revision", &self.revision)
            .field("broken", &self.broken)
            .finish_non_exhaustive()
    }
}

/// Whether a statement is an `INSERT`, which waits for data when it has no
/// `VALUES` or `SELECT` of its own.
fn is_insert(sql: &str) -> bool {
    let mut s = sql.trim_start();
    loop {
        if let Some(r) = s.strip_prefix("--") {
            s = r.split_once('\n').map_or("", |x| x.1).trim_start();
        } else if let Some(r) = s.strip_prefix("/*") {
            s = r.split_once("*/").map_or("", |x| x.1).trim_start();
        } else {
            break;
        }
    }
    s.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("insert"))
}

/// An insert's statement as it is sent: ending with `VALUES`, after which
/// the native protocol takes the data in blocks. Placeholders after
/// `VALUES`, as in `INSERT INTO t VALUES (?, ?)`, are dropped: the rows
/// come with `append`. A statement that names a format is sent as it is.
fn insert_sql<'a>(sql: &str, out: &'a mut String) -> Result<&'a str> {
    let t = sql.trim().trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    out.clear();
    let upper = |s: &str, w: &str| s.as_bytes().windows(w.len()).rposition(|x| x.eq_ignore_ascii_case(w.as_bytes()));
    if upper(t, " FORMAT ").is_some() {
        out.push_str(t);
        return Ok(out);
    }
    match upper(t, "VALUES") {
        None => {
            out.push_str(t);
            out.push_str(" VALUES");
        }
        Some(at) => {
            let rest = t.get(at + 6..).unwrap_or_default();
            if !rest.chars().all(|c| matches!(c, ' ' | '\t' | '\n' | '\r' | '(' | ')' | '?' | ',')) {
                return Err(Error::Usage("an insert's rows come with append, not in its VALUES"));
            }
            out.push_str(t.get(..at + 6).unwrap_or_default());
        }
    }
    Ok(out)
}

/// The room a column's name is given, so that names of about the same
/// length that change from one query to the next need no new allocation.
const NAME_ROOM: usize = 64;

/// The client's host name, which the server's query log records.
fn hostname() -> String {
    std::env::var("HOSTNAME").ok().filter(|h| h.len() < 256).unwrap_or_default()
}

impl<S: Connect> Core<S> {
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut stream = S::connect_tcp(&config.host, config.port, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        if config.tls != Tls::Off {
            stream = start_tls(config, stream).await?;
        }
        let mut c = Core::new(stream, config);
        if let Err(e) = c.hello(config).await {
            c.close_now();
            return Err(e);
        }
        c.io.stream.set_timeout(config.io_timeout)?;
        Ok(c)
    }

    fn new(stream: S, config: &Config) -> Self {
        Core {
            io: Io::new(stream, config.max_block_size),
            result: Block::default(),
            aside: Block::default(),
            enc: Vec::new(),
            enc_n: 0,
            snap: Vec::new(),
            insert_rows: 0,
            insert_total: 0,
            insert_block_rows: config.insert_block_rows,
            insert_sql: String::new(),
            revision: 0,
            server: Server::default(),
            client_info: Vec::new(),
            settings: Vec::new(),
            insert_settings: Vec::new(),
            postamble: Vec::new(),
            empty_block: Vec::new(),
            sql: Vec::new(),
            params: Vec::new(),
            scratch: ParamOut::default(),
            compress: config.compress,
            max_block: config.max_block_size,
            broken: false,
            open: false,
            owed_rest: false,
            table_columns: false,
            written: 0,
            progress: Progress::default(),
            query_id: String::new(),
            logs: Vec::new(),
            logs_n: 0,
            logs_dropped: 0,
            ext: Vec::new(),
            ext_parts: Vec::new(),
            inserted: 0,
            affected: 0,
        }
    }

    /// Trades hellos, then encodes what every query carries.
    async fn hello(&mut self, config: &Config) -> Result<()> {
        let w = &mut self.io.wbuf;
        w.clear();
        w.push(C_HELLO);
        put_str(w, CLIENT_NAME.as_bytes());
        put_uvarint(w, VERSION_MAJOR);
        put_uvarint(w, VERSION_MINOR);
        put_uvarint(w, REVISION);
        put_str(w, config.database.as_bytes());
        put_str(w, config.user.as_bytes());
        put_str(w, config.password.as_bytes());
        self.io.send().await?;
        match self.io.uvarint().await? {
            S_HELLO => {}
            S_EXCEPTION => return Err(self.exception().await?),
            _ => return Err(Error::Protocol("a packet in place of the server's hello")),
        }
        let s = &mut self.server;
        self.io.string_into(&mut s.name).await?;
        s.major = self.io.uvarint().await?;
        s.minor = self.io.uvarint().await?;
        self.revision = self.io.uvarint().await?.min(REVISION);
        if self.revision >= REV_SERVER_TIMEZONE {
            self.io.string_into(&mut s.timezone).await?;
        }
        if self.revision >= REV_SERVER_DISPLAY_NAME {
            self.io.string_into(&mut s.display_name).await?;
        }
        if self.revision >= REV_VERSION_PATCH {
            s.patch = self.io.uvarint().await?;
        }
        if self.revision >= REV_PASSWORD_RULES {
            // The rules a new password must meet, of no use to a client
            // that sets none: a pattern and its message each.
            let rules = self.io.count(1 << 16).await?;
            for _ in 0..rules {
                self.io.skip_string().await?;
                self.io.skip_string().await?;
            }
        }
        if self.revision >= REV_INTERSERVER_SECRET_V2 {
            // A nonce for the secret shared between a cluster's servers.
            self.io.take(8).await?;
        }
        if self.revision >= REV_ADDENDUM {
            // The quota key, empty.
            self.io.wbuf.clear();
            put_str(&mut self.io.wbuf, b"");
            self.io.send().await?;
        }
        self.encode_constants(config);
        Ok(())
    }

    fn encode_constants(&mut self, config: &Config) {
        let rev = self.revision;
        let b = &mut self.client_info;
        b.clear();
        b.push(QUERY_KIND_INITIAL);
        put_str(b, b""); // initial user
        put_str(b, b""); // initial query id
        put_str(b, b"0.0.0.0:0"); // initial address
        if rev >= REV_INITIAL_QUERY_START {
            b.extend_from_slice(&[0; 8]);
        }
        b.push(INTERFACE_TCP);
        put_str(b, b""); // OS user
        put_str(b, hostname().as_bytes());
        put_str(b, CLIENT_NAME.as_bytes());
        put_uvarint(b, VERSION_MAJOR);
        put_uvarint(b, VERSION_MINOR);
        put_uvarint(b, REVISION);
        if rev >= REV_QUOTA_KEY_IN_CLIENT {
            put_str(b, b"");
        }
        if rev >= REV_DISTRIBUTED_DEPTH {
            put_uvarint(b, 0);
        }
        if rev >= REV_VERSION_PATCH {
            put_uvarint(b, VERSION_PATCH);
        }
        if rev >= REV_OPEN_TELEMETRY {
            b.push(0);
        }
        if rev >= REV_PARALLEL_REPLICAS {
            put_uvarint(b, 0);
            put_uvarint(b, 0);
            put_uvarint(b, 0);
        }
        encode_settings(&config.settings, false, &mut self.settings);
        encode_settings(&config.settings, true, &mut self.insert_settings);
        let p = &mut self.postamble;
        p.clear();
        if rev >= REV_INTERSERVER_SECRET {
            put_str(p, b"");
        }
        put_uvarint(p, STAGE_COMPLETE);
        put_uvarint(p, self.compress as u64);
        let w = &mut self.io.wbuf;
        w.clear();
        w.push(C_DATA);
        put_str(w, b"");
        let from = w.len();
        put_block_info(w);
        put_uvarint(w, 0);
        put_uvarint(w, 0);
        if self.compress {
            self.io.compress_from(from);
        }
        self.empty_block = std::mem::replace(&mut self.io.wbuf, Vec::with_capacity(4096));
    }

    // ---- the connection's state -----------------------------------------------

    /// Marks the connection unusable after an error that leaves it in an
    /// unknown state.
    #[cold]
    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.broken = true;
            self.open = false;
            self.io.shutdown();
        }
        e
    }

    /// Fails on a closed connection; otherwise reads what dropped rows left
    /// unread, so a new request can be written.
    #[inline]
    pub(crate) async fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.broken = true;
        }
        if self.broken {
            return Err(Error::Closed);
        }
        if self.owed_rest {
            self.settle().await?;
        }
        if self.open {
            // A reply still unread that nothing owes: the state is unknown.
            self.close_now();
            return Err(Error::Closed);
        }
        Ok(())
    }

    /// Reads and discards the reply dropped rows left.
    #[cold]
    pub(crate) async fn settle(&mut self) -> Result<()> {
        if std::mem::take(&mut self.owed_rest) {
            self.drain_result(0).await?;
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    /// Whether the connection is idle, with nothing unread: what a pool may
    /// lend again as it is.
    pub(crate) fn is_idle(&self) -> bool {
        !self.is_closed() && !self.open && !self.owed_rest
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        if self.is_closed() || self.open || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.close_now();
        }
        !self.broken
    }

    pub(crate) fn affected_rows(&self) -> u64 {
        self.affected
    }

    /// Ends the connection without waiting: the protocol has no goodbye.
    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.open = false;
        self.io.shutdown();
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.result.columns()
    }

    /// Row `r` of the result's block.
    #[inline(always)]
    pub(crate) fn row(&self, r: usize) -> Row<'_> {
        let b = &self.result;
        Row { data: self.io.buf.get(b.start..b.start + b.len).unwrap_or_default(), cols: b.columns(), row: r }
    }

    // ---- requests -------------------------------------------------------------

    /// Sends a Query packet, and the empty block that says no external
    /// tables follow.
    async fn send_query<P: Params + ?Sized>(&mut self, sql: &str, params: &P, insert: bool) -> Result<()> {
        let bound = params.count() > 0;
        if bound {
            if self.revision < REV_PARAMETERS {
                return Err(Error::Unsupported("query parameters on a server this old"));
            }
            self.sql.clear();
            self.params.clear();
            let mut b = Binder {
                sql: sql.as_bytes(),
                at: 0,
                out: &mut self.sql,
                params: &mut self.params,
                scratch: &mut self.scratch,
                n: 0,
            };
            params.encode(&mut b)?;
            b.finish()?;
        }
        let w = &mut self.io.wbuf;
        w.clear();
        w.push(C_QUERY);
        put_str(w, self.query_id.as_bytes()); // empty: the server makes one
        self.query_id.clear();
        w.extend_from_slice(&self.client_info);
        w.extend_from_slice(if insert { &self.insert_settings } else { &self.settings });
        w.extend_from_slice(&self.postamble);
        if bound {
            put_str(w, &self.sql);
            w.extend_from_slice(&self.params);
        } else {
            put_str(w, sql.as_bytes());
        }
        if self.revision >= REV_PARAMETERS {
            put_str(w, b""); // the end of the parameters
        }
        let mut at = 0;
        for &(name_end, block_end) in &self.ext_parts {
            let w = &mut self.io.wbuf;
            w.push(C_DATA);
            put_str(w, self.ext.get(at..name_end).unwrap_or_default());
            let from = w.len();
            w.extend_from_slice(self.ext.get(name_end..block_end).unwrap_or_default());
            if self.compress {
                self.io.compress_from(from);
            }
            at = block_end;
        }
        self.ext.clear();
        self.ext_parts.clear();
        if self.ext.capacity() > BUF_KEEP {
            self.ext = Vec::new();
        }
        self.io.wbuf.extend_from_slice(&self.empty_block);
        if self.sql.capacity() > BUF_KEEP || self.params.capacity() > BUF_KEEP {
            self.sql = Vec::new();
            self.params = Vec::new();
        }
        self.written = 0;
        self.inserted = 0;
        self.progress = Progress::default();
        self.logs_n = 0;
        self.logs_dropped = 0;
        self.table_columns = false;
        self.result.rows = 0;
        self.io.start_reply();
        let r = self.io.send().await;
        self.open = r.is_ok();
        r.map_err(|e| self.fatal(e))
    }

    // ---- replies ----------------------------------------------------------------

    /// Reads packets until one its caller handles: Data, whose block it
    /// reads into the result (or aside), EndOfStream or Pong. An exception
    /// ends the exchange and is the error, the connection still good.
    async fn receive(&mut self, into_result: bool) -> Result<u64> {
        match self.receive_inner(into_result).await {
            Ok(p) => {
                if p == S_END_OF_STREAM {
                    self.open = false;
                }
                Ok(p)
            }
            Err(e) => {
                self.open = false;
                Err(self.fatal(e))
            }
        }
    }

    async fn receive_inner(&mut self, into_result: bool) -> Result<u64> {
        let (rev, max, compress) = (self.revision, self.max_block, self.compress);
        loop {
            self.io.start_reply();
            let packet = self.io.uvarint().await?;
            match packet {
                S_DATA => {
                    self.io.skip_string().await?;
                    let blk = if into_result { &mut self.result } else { &mut self.aside };
                    read_data(&mut self.io, blk, rev, max, compress).await?;
                    return Ok(packet);
                }
                S_END_OF_STREAM | S_PONG => return Ok(packet),
                S_EXCEPTION => return Err(self.exception().await?),
                S_PROGRESS => self.progress().await?,
                S_PROFILE_INFO => {
                    // rows, blocks, bytes, applied_limit, rows_before_limit,
                    // calculated_rows_before_limit.
                    for varint in [true, true, true, false, true, false] {
                        if varint {
                            self.io.uvarint().await?;
                        } else {
                            self.io.take(1).await?;
                        }
                    }
                }
                S_PROFILE_EVENTS => {
                    self.io.skip_string().await?;
                    read_data(&mut self.io, &mut self.aside, rev, max, false).await?;
                    self.count_inserted();
                }
                S_TOTALS | S_EXTREMES => {
                    self.io.skip_string().await?;
                    read_data(&mut self.io, &mut self.aside, rev, max, compress).await?;
                }
                S_LOG => {
                    self.io.skip_string().await?;
                    read_data(&mut self.io, &mut self.aside, rev, max, false).await?;
                    self.take_logs();
                }
                S_TABLE_COLUMNS => {
                    self.io.skip_string().await?;
                    self.io.skip_string().await?;
                    self.table_columns = true;
                }
                S_PART_UUIDS => {
                    let n = self.io.count(max / 16).await?;
                    self.io.take(16 * n).await?;
                }
                S_TIMEZONE_UPDATE => self.io.skip_string().await?,
                _ => return Err(Error::Protocol("an unexpected packet")),
            }
        }
    }

    /// Reads an Exception packet, nested exceptions and all.
    async fn exception(&mut self) -> Result<Error> {
        let mut e = DbError::default();
        for i in 0..64 {
            let code = self.io.u32().await? as i32;
            if i == 0 {
                e.code = code;
                self.io.string_into(&mut e.name).await?;
                self.io.string_into(&mut e.message).await?;
            } else {
                self.io.skip_string().await?;
                let (at, n) = self.io.string().await?;
                e.message.push('\n');
                e.message.push_str(&String::from_utf8_lossy(self.io.slice(at, n)));
            }
            self.io.skip_string().await?; // the stack trace
            if self.io.u8().await? == 0 {
                return Ok(Error::Db(Box::new(e)));
            }
        }
        Err(Error::Protocol("exceptions nested too deep"))
    }

    async fn progress(&mut self) -> Result<()> {
        let rev = self.revision;
        // The fields each revision sends, in their order.
        let all = [
            Some(0),
            Some(1),
            Some(2),
            (rev >= REV_TOTAL_BYTES_IN_PROGRESS).then_some(3),
            (rev >= REV_CLIENT_WRITE_INFO).then_some(4),
            (rev >= REV_CLIENT_WRITE_INFO).then_some(5),
            (rev >= REV_ELAPSED_IN_PROGRESS).then_some(6),
        ];
        let p = &mut self.progress;
        for i in all.into_iter().flatten() {
            let v = self.io.uvarint().await?;
            let f = match i {
                0 => &mut p.read_rows,
                1 => &mut p.read_bytes,
                2 => &mut p.total_rows_to_read,
                3 => &mut p.total_bytes_to_read,
                4 => &mut p.written_rows,
                5 => &mut p.written_bytes,
                _ => &mut p.elapsed_ns,
            };
            *f = f.saturating_add(v);
        }
        self.written = p.written_rows;
        Ok(())
    }

    /// Keeps the lines of a block of the server's log.
    fn take_logs(&mut self) {
        let b = &self.aside;
        let cols = b.columns();
        let at = |n: &str| cols.iter().position(|c| c.name == n);
        let (time, micros, host, query, thread, priority, source, text) = (
            at("event_time"),
            at("event_time_microseconds"),
            at("host_name"),
            at("query_id"),
            at("thread_id"),
            at("priority"),
            at("source"),
            at("text"),
        );
        let data = self.io.buf.get(b.start..b.start + b.len).unwrap_or_default();
        for row in 0..b.rows {
            if self.logs_n >= MAX_LOGS {
                self.logs_dropped += (b.rows - row) as u64;
                return;
            }
            let r = Row { data, cols, row };
            if self.logs.len() <= self.logs_n {
                self.logs.push(ServerLog::default());
            }
            let Some(l) = self.logs.get_mut(self.logs_n) else { return };
            self.logs_n += 1;
            let int = |i: Option<usize>| i.and_then(|i| r.get::<i64, usize>(i).ok()).unwrap_or(0);
            l.set_time(int(time) as u32, int(micros) as u32);
            l.thread_id = int(thread) as u64;
            l.priority = int(priority) as i8;
            for (out, i) in
                [(&mut l.host, host), (&mut l.query_id, query), (&mut l.source, source), (&mut l.text, text)]
            {
                out.clear();
                if let Some(v) = i.and_then(|i| r.get::<&[u8], usize>(i).ok()) {
                    out.push_str(&String::from_utf8_lossy(v));
                }
            }
        }
    }

    // ---- what a query reports, and what it is sent with -----------------------

    pub(crate) fn progress_now(&self) -> Progress {
        self.progress
    }

    pub(crate) fn server_logs(&self) -> (&[ServerLog], u64) {
        (self.logs.get(..self.logs_n).unwrap_or_default(), self.logs_dropped)
    }

    pub(crate) fn set_query_id(&mut self, id: &str) {
        self.query_id.clear();
        self.query_id.push_str(id);
    }

    pub(crate) fn external_table(&mut self, t: &ExternalTable) -> Result<()> {
        let mut at = 0;
        for &(name_end, block_end) in &self.ext_parts {
            if self.ext.get(at..name_end) == Some(t.name.as_bytes()) {
                return Err(Error::Usage("two external tables of the same name"));
            }
            at = block_end;
        }
        self.ext.extend_from_slice(t.name.as_bytes());
        let name_end = self.ext.len();
        t.encode(&mut self.ext, self.revision);
        self.ext_parts.push((name_end, self.ext.len()));
        Ok(())
    }

    /// Stops a query by its id, as `KILL QUERY ... SYNC`: from another
    /// connection, since this one waits on nothing else while a query
    /// runs. Whether a query of that id was found.
    pub(crate) async fn kill_query(&mut self, id: &str) -> Result<bool> {
        let mut sql = String::with_capacity(48 + id.len());
        sql.push_str("KILL QUERY WHERE query_id = '");
        for c in id.chars() {
            if c == '\\' || c == '\'' {
                sql.push('\\');
            }
            sql.push(c);
        }
        sql.push_str("' SYNC");
        let n = self.for_each(&sql, &(), |_| Ok(())).await?;
        Ok(n > 0)
    }

    /// Adds up the InsertedRows of a block of profile events: what an
    /// insert of blocks wrote.
    fn count_inserted(&mut self) {
        let b = &self.aside;
        let cols = b.columns();
        let (Some(name), Some(value)) =
            (cols.iter().position(|c| c.name == "name"), cols.iter().position(|c| c.name == "value"))
        else {
            return;
        };
        let data = self.io.buf.get(b.start..b.start + b.len).unwrap_or_default();
        let (Some(nc), Some(vc)) = (cols.get(name), cols.get(value)) else { return };
        for row in 0..b.rows {
            let r = Row { data, cols, row };
            if r.get::<&[u8], usize>(name).ok() == Some(&b"InsertedRows"[..]) {
                if let Ok(n) = r.get::<i64, usize>(value) {
                    self.inserted = self.inserted.saturating_add(n.max(0) as u64);
                }
            }
        }
        let _ = (nc, vc);
    }

    /// Reads the next block of rows into the result: false at the end.
    pub(crate) async fn next_block(&mut self) -> Result<bool> {
        self.result.rows = 0;
        loop {
            match self.receive(true).await? {
                S_DATA if self.result.rows > 0 => return Ok(true),
                S_DATA => {}
                S_END_OF_STREAM => return Ok(false),
                _ => return Err(self.fatal(Error::Protocol("a pong in a query's reply"))),
            }
        }
    }

    /// Reads the rest of a result and discards it, cancelling the query
    /// once more than a few blocks have come: a small result has ended by
    /// then and costs no Cancel.
    pub(crate) async fn drain_result(&mut self, mut blocks: u32) -> Result<()> {
        let mut cancelled = false;
        while self.open {
            if !cancelled && blocks >= 3 {
                cancelled = true;
                self.io.wbuf.clear();
                self.io.wbuf.push(C_CANCEL);
                if let Err(e) = self.io.send().await {
                    return Err(self.fatal(e));
                }
            }
            match self.receive(true).await {
                Ok(S_DATA) => blocks += 1,
                Ok(S_END_OF_STREAM) => {}
                Ok(_) => return Err(self.fatal(Error::Protocol("a pong in a query's reply"))),
                Err(e) if e.is_fatal() => return Err(e),
                Err(_) => {}
            }
        }
        Ok(())
    }

    // ---- what the public API runs -------------------------------------------

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
        self.check().await?;
        self.send_query(sql, params, false).await?;
        let mut ended = false;
        loop {
            match self.receive(true).await? {
                S_DATA => {
                    // An INSERT with no data of its own waits for blocks:
                    // it gets none.
                    if !ended && self.result.rows == 0 && (self.table_columns || is_insert(sql)) {
                        ended = true;
                        self.send_empty_block().await?;
                    }
                }
                S_END_OF_STREAM => break,
                _ => return Err(self.fatal(Error::Protocol("a pong in a query's reply"))),
            }
        }
        self.affected = self.written.max(self.inserted);
        Ok(self.affected)
    }

    async fn send_empty_block(&mut self) -> Result<()> {
        self.io.wbuf.clear();
        self.io.wbuf.extend_from_slice(&self.empty_block);
        self.io.send().await.map_err(|e| self.fatal(e))
    }

    pub(crate) async fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<RawRows<'_, S>> {
        self.check().await?;
        self.send_query(sql, params, false).await?;
        // The header: the result's columns, in a block of no rows.
        let done = match self.receive(true).await? {
            S_DATA => false,
            S_END_OF_STREAM => {
                self.result.n = 0;
                true
            }
            _ => return Err(self.fatal(Error::Protocol("a pong in a query's reply"))),
        };
        Ok(RawRows { conn: self, row: 0, done, count: 0, blocks: 1 })
    }

    pub(crate) async fn query_opt<R: FromRow, P: Params + ?Sized>(
        &mut self,
        sql: &str,
        params: &P,
    ) -> Result<Option<R>> {
        let mut rows = self.query(sql, params).await?;
        let first = rows.next().await?.map(|row| R::from_row(&row));
        rows.finish_quietly().await?;
        first.transpose()
    }

    pub(crate) async fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<R>> {
        let mut rows = self.query(sql, params).await?;
        let mut out = Vec::new();
        let mut err = None;
        loop {
            let row = if rows.ready() {
                rows.take()
            } else {
                match rows.next().await? {
                    Some(row) => row,
                    None => break,
                }
            };
            match R::from_row(&row) {
                Ok(v) => out.push(v),
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        rows.finish_quietly().await?;
        match err {
            Some(e) => Err(e),
            None => Ok(out),
        }
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut rows = self.query(sql, params).await?;
        let mut n = 0;
        let mut err = None;
        loop {
            let row = if rows.ready() {
                rows.take()
            } else {
                match rows.next().await? {
                    Some(row) => row,
                    None => break,
                }
            };
            if let Err(e) = f(&row) {
                err = Some(e);
                break;
            }
            n += 1;
        }
        rows.finish_quietly().await?;
        match err {
            Some(e) => Err(e),
            None => Ok(n),
        }
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.check().await?;
        self.io.start_reply();
        self.io.wbuf.clear();
        self.io.wbuf.push(C_PING);
        self.io.send().await.map_err(|e| self.fatal(e))?;
        self.open = true;
        match self.receive(false).await? {
            S_PONG => {
                self.open = false;
                Ok(())
            }
            _ => Err(self.fatal(Error::Protocol("a packet in place of a pong"))),
        }
    }

    // ---- inserts ---------------------------------------------------------------

    /// Starts an insert: sends the statement and reads the columns the
    /// server wants.
    pub(crate) async fn insert_begin(&mut self, sql: &str) -> Result<()> {
        self.check().await?;
        let mut q = std::mem::take(&mut self.insert_sql);
        let r = match insert_sql(sql, &mut q) {
            Ok(q) => self.send_query(q, &(), true).await,
            Err(e) => Err(e),
        };
        self.insert_sql = q;
        r?;
        match self.receive(true).await? {
            S_DATA => {}
            S_END_OF_STREAM => {
                return Err(Error::Usage(
                    "the statement takes no rows: an insert is INSERT INTO t [(columns)] with neither VALUES nor SELECT",
                ));
            }
            _ => return Err(self.fatal(Error::Protocol("a pong in a query's reply"))),
        }
        let n = self.result.n;
        if self.enc.len() < n {
            self.enc.resize_with(n, EncCol::default);
        }
        for (e, c) in self.enc.iter_mut().zip(self.result.columns()) {
            if let Err(err) = e.prepare(&c.name, &c.type_name) {
                // The server waits for data that cannot be sent.
                self.close_now();
                return Err(err);
            }
        }
        self.enc_n = n;
        self.insert_rows = 0;
        self.insert_total = 0;
        Ok(())
    }

    /// Appends a row to the insert's block; `true` once it is full, for
    /// [`flush_insert`](Self::flush_insert) to send. Most rows end here and
    /// need no future. A row that fails leaves the block as it was.
    #[inline]
    pub(crate) fn insert_row<R: InsertRow + ?Sized>(&mut self, row: &R) -> Result<bool> {
        let n = self.enc_n;
        append_row(self.enc.get_mut(..n).unwrap_or_default(), &mut self.snap, row)?;
        self.insert_rows += 1;
        Ok(self.insert_rows >= self.insert_block_rows)
    }

    /// Sends the rows gathered as one block.
    pub(crate) async fn flush_insert(&mut self) -> Result<()> {
        let n = self.enc_n;
        let w = &mut self.io.wbuf;
        w.clear();
        w.push(C_DATA);
        put_str(w, b"");
        let from = w.len();
        put_block(w, self.enc.get(..n).unwrap_or_default(), self.insert_rows, self.revision);
        if self.compress {
            self.io.compress_from(from);
        }
        self.io.send().await.map_err(|e| self.fatal(e))?;
        for c in self.enc.iter_mut().take(n) {
            c.clear();
        }
        self.insert_total += self.insert_rows as u64;
        self.insert_rows = 0;
        Ok(())
    }

    /// Sends what is left and the empty block that ends the data, and reads
    /// the server's answer: the rows inserted.
    pub(crate) async fn insert_end(&mut self) -> Result<u64> {
        if self.insert_rows > 0 {
            self.flush_insert().await?;
        }
        self.send_empty_block().await?;
        if self.receive(false).await? != S_END_OF_STREAM {
            return Err(self.fatal(Error::Protocol("a packet out of place after an insert")));
        }
        self.affected = self.insert_total;
        Ok(self.insert_total)
    }

    /// The rows gathered and not yet sent.
    pub(crate) fn insert_pending(&self) -> usize {
        self.insert_rows
    }

    /// The insert's columns.
    pub(crate) fn insert_columns(&self) -> &[Column] {
        self.result.columns()
    }
}

/// Appends a row's values to their columns; a row that fails leaves the
/// columns as they were.
pub(crate) fn append_row<R: InsertRow + ?Sized>(
    cols: &mut [EncCol],
    snap: &mut Vec<(usize, usize)>,
    row: &R,
) -> Result<()> {
    let n = cols.len();
    snap.clear();
    for c in cols.iter_mut() {
        if let ([b], [k]) = (&c.bufs[..], &c.counts[..]) {
            c.mark = (b.len(), *k);
        } else {
            snap.extend(c.bufs.iter().zip(&c.counts).map(|(b, &k)| (b.len(), k)));
        }
    }
    let mut w = RowWriter { cols: &mut *cols, i: 0 };
    let r = row
        .write_row(&mut w)
        .and_then(|()| if w.i == n { Ok(()) } else { Err(Error::Usage("fewer values in the row than the columns")) });
    if r.is_err() {
        let mut s = snap.iter();
        for c in cols.iter_mut() {
            if let ([b], [k]) = (&mut c.bufs[..], &mut c.counts[..]) {
                b.truncate(c.mark.0);
                *k = c.mark.1;
                continue;
            }
            for (b, k) in c.bufs.iter_mut().zip(c.counts.iter_mut()) {
                if let Some(&(len, count)) = s.next() {
                    b.truncate(len);
                    *k = count;
                }
            }
        }
    }
    r
}

/// Encodes a block of `rows` rows of the columns' values.
pub(crate) fn put_block(w: &mut Vec<u8>, cols: &[EncCol], rows: usize, rev: u64) {
    put_block_info(w);
    put_uvarint(w, cols.len() as u64);
    put_uvarint(w, rows as u64);
    for c in cols {
        put_str(w, c.col.name.as_bytes());
        put_str(w, c.send_type.as_bytes());
        if rev >= REV_CUSTOM_SERIALIZATION {
            w.push(0);
        }
        for b in &c.bufs {
            w.extend_from_slice(b);
        }
    }
}

/// Encodes settings as a Query packet carries them, each flagged
/// important, so that a misspelled one is an error rather than ignored,
/// and the list ended by an empty name.
fn encode_settings(settings: &[(String, String)], insert: bool, out: &mut Vec<u8>) {
    out.clear();
    for (k, v) in settings {
        put_str(out, k.as_bytes());
        put_uvarint(out, SETTING_IMPORTANT);
        put_str(out, v.as_bytes());
    }
    // JSON columns as their text, which the driver reads, with their
    // 64-bit integers as numbers; and an insert's blocks written as they
    // come rather than held back for an asynchronous insert, which would
    // make each one wait. Not flagged important, so that a server without
    // such a setting ignores it.
    let extra: [(&str, &str, bool); 4] = [
        ("output_format_native_write_json_as_string", "1", true),
        // Dynamic columns with each block's types named in its prefix.
        ("output_format_native_use_flattened_dynamic_and_json_serialization", "1", true),
        ("output_format_json_quote_64bit_integers", "0", true),
        ("async_insert", "0", insert),
    ];
    for (k, v, on) in extra {
        if on && !settings.iter().any(|(n, _)| n == k) {
            put_str(out, k.as_bytes());
            put_uvarint(out, 0);
            put_str(out, v.as_bytes());
        }
    }
    put_str(out, b"");
}

/// Reads a block's packet body, compressed or not.
async fn read_data<S: Transport>(
    io: &mut Io<S>,
    blk: &mut Block,
    rev: u64,
    max: usize,
    compressed: bool,
) -> Result<()> {
    if compressed {
        io.begin_frames();
        read_block(io, blk, rev, max).await?;
        io.end_frames()?;
    } else {
        read_block(io, blk, rev, max).await?;
    }
    blk.start = io.pin;
    Ok(())
}

/// Reads a block, reusing the decoders of the columns whose type is the
/// same as the last block's.
async fn read_block<S: Transport>(io: &mut Io<S>, blk: &mut Block, rev: u64, max: usize) -> Result<()> {
    // The header fields, which the driver has no use for.
    let mut ended = false;
    for _ in 0..8 {
        match io.uvarint().await? {
            0 => {
                ended = true;
                break;
            }
            1 => drop(io.take(1).await?),
            2 => drop(io.take(4).await?),
            _ => return Err(Error::Protocol("an unknown block info field")),
        }
    }
    if !ended {
        return Err(Error::Protocol("a block info that does not end"));
    }
    let ncols = io.count(1 << 16).await?;
    let rows = io.count(max).await?;
    io.pin_here();
    blk.rows = 0;
    blk.len = 0;
    if ncols == 0 {
        // The empty block that ends a result: it says nothing of the
        // columns, which stay as the header named them.
        if rows != 0 {
            return Err(Error::Protocol("a block of rows and no columns"));
        }
        return Ok(());
    }
    if blk.cols.len() < ncols {
        blk.cols.resize_with(ncols, Column::default);
    }
    blk.n = ncols;
    for i in 0..ncols {
        let Some(col) = blk.cols.get_mut(i) else { break };
        let (at, n) = io.string().await?;
        let name = io.slice(at, n);
        if col.name.as_bytes() != name {
            // Names that change with each query, as those of expressions
            // with literals in them, fit in room kept from the first.
            col.name.clear();
            col.name.reserve(name.len().max(NAME_ROOM));
            col.name.push_str(&String::from_utf8_lossy(name));
        }
        let (at, n) = io.string().await?;
        let ty = io.slice(at, n);
        if col.type_name.as_bytes() != ty || col.nodes.is_empty() {
            let ty = std::str::from_utf8(ty).map_err(|_| Error::Protocol("a column type that is not UTF-8"))?;
            // A type the driver cannot read cannot be skipped either: the
            // error closes the connection.
            col.set_type(ty, false)?;
        }
        col.begin();
        if rev >= REV_CUSTOM_SERIALIZATION && io.u8().await? != 0 {
            // Each node's serialization kind: sparse, or not.
            let mut k = 0;
            while k < col.nodes.len() {
                let kind = io.u8().await?;
                k = col.kind(k, kind)?;
            }
        }
        let mut pos = io.r - io.pin;
        loop {
            let data = io.buf.get(io.pin..io.w).unwrap_or_default();
            let need = col.read(data, &mut pos, rows, max)?;
            io.r = io.pin + pos;
            if need == 0 {
                break;
            }
            io.fill(io.w - io.r + need).await?;
        }
    }
    blk.rows = rows;
    blk.len = io.r - io.pin;
    Ok(())
}

/// The rows of a result, read block by block.
pub(crate) struct RawRows<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    row: usize,
    pub(crate) done: bool,
    count: u64,
    blocks: u32,
}

impl<'c, S: Connect> RawRows<'c, S> {
    /// Whether the block read holds the next row, which [`take`](Self::take)
    /// then returns without a future: the path of all but a block's last row.
    #[inline(always)]
    pub(crate) fn ready(&self) -> bool {
        !self.done && self.row < self.conn.result.rows
    }

    /// The next row of the block read, after [`ready`](Self::ready).
    #[inline(always)]
    pub(crate) fn take(&mut self) -> Row<'_> {
        let r = self.row;
        self.row += 1;
        self.count += 1;
        self.conn.row(r)
    }

    #[inline]
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        loop {
            if self.done {
                return Ok(None);
            }
            if self.row < self.conn.result.rows {
                break;
            }
            match self.conn.next_block().await {
                Ok(true) => {
                    self.row = 0;
                    self.blocks += 1;
                }
                Ok(false) => {
                    self.done = true;
                    return Ok(None);
                }
                Err(e) => {
                    self.done = true;
                    return Err(e);
                }
            }
        }
        let r = self.row;
        self.row += 1;
        self.count += 1;
        Ok(Some(self.conn.row(r)))
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.conn.columns()
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.count)
    }

    /// Stops reading: the rest of the reply is read and discarded.
    pub(crate) async fn finish_quietly(&mut self) -> Result<()> {
        if !self.done {
            self.done = true;
            self.conn.drain_result(self.blocks).await?;
        }
        Ok(())
    }

    /// Reads the rest, ignoring errors other than the connection's own.
    pub(crate) async fn drain(&mut self) {
        let _ = self.finish_quietly().await;
    }

    /// What dropping unread rows does without waiting: the rest of the
    /// reply is read before the connection's next request.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if !self.done {
            self.done = true;
            if self.conn.open && !self.conn.is_closed() {
                self.conn.owed_rest = true;
            }
        }
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, sock: S) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        Tls::VerifyCa => TlsMode::VerifyCa,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions { mode, root_cert: config.tls_ca.clone(), client_cert: None, client_key: None };
    let name = if config.tls_server_name.is_empty() { &config.host } else { &config.tls_server_name };
    sock.start_tls(&options, name).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inserts() {
        assert!(is_insert("INSERT INTO t"));
        assert!(is_insert("  -- c\n/* x */ insert into t"));
        assert!(!is_insert("SELECT 1"));
        assert!(!is_insert("ins"));
        let mut s = String::new();
        assert_eq!(insert_sql("INSERT INTO t (a, b);", &mut s).unwrap(), "INSERT INTO t (a, b) VALUES");
        assert_eq!(insert_sql("insert into t values (?, ?)", &mut s).unwrap(), "insert into t values");
        assert_eq!(insert_sql("INSERT INTO t FORMAT Native", &mut s).unwrap(), "INSERT INTO t FORMAT Native");
        assert!(insert_sql("INSERT INTO t VALUES (1, 2)", &mut s).is_err());
    }
}
