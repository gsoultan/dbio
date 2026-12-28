//! The connection core: HiveServer2's TCLIService over Thrift's binary
//! protocol, written once over any transport.
//!
//! Calls that do not depend on each other's replies go in one write: a
//! statement goes with the closing of the last one's operation, and a
//! query's metadata with its first two fetches. A statement is one round
//! trip, a query two, its later batches fetched one ahead of the rows
//! being read.

use crate::config::{Auth, Config, Tls, Transport};
use crate::error::{DbError, Error, Result, server_text};
use crate::io::{Http, Io};
use crate::row::{
    Batch, ColView, Column, FromRow, K_BINARY, K_BOOL, K_BYTE, K_DOUBLE, K_I16, K_I32, K_I64, K_STRING, Params, Row,
    TYPE_NAMES, bind, type_id,
};
use crate::thrift::{
    BOOL, BYTE, CALL, DOUBLE, EXCEPTION, I16, I32, I64, LIST, MAP, REPLY, Reader, STRING, STRUCT, VERSION_1, Writer,
    fixed_size,
};
use dbio_core::connect::Connect;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

/// HIVE_CLI_SERVICE_PROTOCOL_V8, which every server since Hive 1.2 and
/// every Spark Thrift Server takes.
const PROTOCOL_V8: i32 = 7;
/// V6, the first with results by column.
const PROTOCOL_V6: i32 = 5;

/// `TGetInfoType`.
const INFO_DBMS_NAME: i32 = 17;
const INFO_DBMS_VER: i32 = 18;

/// SASL negotiation statuses.
const SASL_START: u8 = 1;
#[cfg(feature = "gssapi")]
const SASL_OK: u8 = 2;
const SASL_BAD: u8 = 3;
const SASL_ERROR: u8 = 4;
const SASL_COMPLETE: u8 = 5;

/// How long closing may wait for the server.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// A connection's session, its open operation and its last batch.
pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    broken: bool,
    /// The last call's sequence number.
    seq: i32,
    /// The sequence number of the next reply to read.
    read_seq: i32,
    /// The session handle, as the server sent it: its fields and STOP.
    session: Vec<u8>,
    protocol: i32,
    /// The last operation's handle, as the server sent it.
    op: Vec<u8>,
    /// Whether the server holds the operation open; it is closed in the
    /// same write as the next call.
    op_open: bool,
    /// Fetches asked for whose replies are not read yet.
    owed: u8,
    /// Closes of operations whose replies are not read yet.
    closes: u8,
    fetch_size: i32,
    /// The result's columns; entries past `ncols` are kept for their
    /// strings' room.
    cols: Vec<Column>,
    ncols: usize,
    pub(crate) batch: Batch,
    /// The server's limit on each statement, in seconds; 0 for none.
    query_timeout: i64,
    /// A statement started with `submit` that has not finished yet, and
    /// whether it has rows.
    pending: bool,
    has_rows: bool,
}

/// A statement's state on the server (`TOperationState`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OpState {
    /// Accepted, not started.
    Initialized,
    /// Running.
    Running,
    /// Done: its rows, if any, can be read.
    Finished,
    /// Cancelled.
    Canceled,
    /// Closed.
    Closed,
    /// Failed.
    Error,
    /// A state the server does not know.
    Unknown,
    /// Waiting to run.
    Pending,
    /// Past its query timeout.
    TimedOut,
}

impl OpState {
    fn from_i32(n: i32) -> Self {
        match n {
            0 => OpState::Initialized,
            1 => OpState::Running,
            2 => OpState::Finished,
            3 => OpState::Canceled,
            4 => OpState::Closed,
            5 => OpState::Error,
            7 => OpState::Pending,
            8 => OpState::TimedOut,
            _ => OpState::Unknown,
        }
    }

    /// Whether the statement is still to finish.
    pub fn is_running(self) -> bool {
        matches!(self, OpState::Initialized | OpState::Running | OpState::Pending)
    }
}

/// Where a statement started with `submit` stands.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OpStatus {
    /// Its state.
    pub state: OpState,
    /// How far along it is, from 0 to 1, when the engine says (Tez and
    /// LLAP do).
    pub progress: Option<f64>,
    /// Rows it changed, when the server says.
    pub rows_modified: Option<i64>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("protocol", &(self.protocol + 1))
            .field("closed", &self.broken)
            .finish_non_exhaustive()
    }
}

/// A server that hung up on a login: an I/O error, as it may only be
/// restarting, that says what else it may be.
fn hung_up(why: &'static str) -> Error {
    Error::Io(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, why))
}

impl<S: Connect> Core<S> {
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let deadline = config.connect_timeout.and_then(|d| Instant::now().checked_add(d));
        let http = config.transport == Transport::Http;
        let framed = matches!(config.auth, Auth::Plain | Auth::Kerberos) && !http;
        if http && config.auth == Auth::Kerberos {
            return Err(Error::Config("Kerberos takes the binary transport"));
        }
        // The HTTP head is checked before anything is sent.
        let http_head = if http {
            let login = (config.auth == Auth::Plain).then(|| login(config));
            Some(Http::new(&config.host, config.port, &config.http_path, login, &config.http_headers)?)
        } else {
            None
        };
        let mut stream = S::connect_tcp(&config.host, config.port, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        if config.tls != Tls::Off {
            stream = start_tls(config, &config.host, stream).await?;
        }
        let mut c = Core {
            io: Io::new(stream, framed, config.max_message),
            broken: false,
            seq: 0,
            read_seq: 1,
            session: Vec::with_capacity(64),
            protocol: 0,
            op: Vec::with_capacity(64),
            op_open: false,
            owed: 0,
            closes: 0,
            fetch_size: config.fetch_size.min(i32::MAX as u32) as i32,
            cols: Vec::new(),
            ncols: 0,
            batch: Batch::default(),
            query_timeout: config.query_timeout.map_or(0, |d| d.as_secs().clamp(1, i64::MAX as u64) as i64),
            pending: false,
            has_rows: false,
        };
        c.io.deadline = deadline;
        c.io.http = http_head;
        let r = async {
            match config.auth {
                Auth::Plain if framed => c.sasl_plain(config).await?,
                Auth::Kerberos => c.sasl_gssapi(config).await?,
                _ => {}
            }
            c.open_session(config).await?;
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

    /// Logs in with SASL PLAIN: the mechanism and the response in one
    /// write, the verdict in one reply.
    async fn sasl_plain(&mut self, config: &Config) -> Result<()> {
        let (user, password) = login(config);
        let resp_len = 2 + user.len() + password.len();
        let resp_len = u32::try_from(resp_len).map_err(|_| Error::Config("a login over 4 GiB"))?;
        let w = &mut self.io.wbuf;
        w.clear();
        w.push(SASL_START);
        w.extend_from_slice(&5u32.to_be_bytes());
        w.extend_from_slice(b"PLAIN");
        w.push(SASL_COMPLETE);
        w.extend_from_slice(&resp_len.to_be_bytes());
        w.push(0);
        w.extend_from_slice(user.as_bytes());
        w.push(0);
        w.extend_from_slice(password.as_bytes());
        let sent = self.io.flush().await;
        // The password leaves no copy behind.
        self.io.wbuf.fill(0);
        sent?;
        let (status, payload) = match self.io.read_sasl().await {
            Ok(v) => v,
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(hung_up("the server hung up during the login; is it set to NOSASL?"));
            }
            Err(e) => return Err(e),
        };
        match status {
            SASL_COMPLETE => Ok(()),
            SASL_BAD | SASL_ERROR => Err(Error::Auth(server_text(payload).into())),
            _ => Err(Error::Protocol("the server does not speak SASL; is it set to NOSASL?")),
        }
    }

    /// Logs in with SASL GSSAPI (RFC 4752) over the Thrift SASL
    /// transport: START with the mechanism, then the context's tokens
    /// as OK messages until the server answers COMPLETE.
    #[cfg(feature = "gssapi")]
    async fn sasl_gssapi(&mut self, config: &Config) -> Result<()> {
        use dbio_core::gss;
        let kerr = |e: gss::Error| Error::Kerberos(e.0.into_boxed_str());
        let target = config.service_principal();
        let user = (!config.user.is_empty()).then_some(config.user.as_str());
        let (mut ctx, first) = gss::Client::new(&target, user, gss::Options::default()).map_err(kerr)?;
        self.io.wbuf.clear();
        self.sasl_send(SASL_START, b"GSSAPI")?;
        self.sasl_send(SASL_OK, &first)?;
        self.io.flush().await?;
        // A few round trips at most: the context, then the security layer.
        for _ in 0..10 {
            let (status, payload) = match self.io.read_sasl().await {
                Ok(v) => v,
                Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Err(hung_up("the server hung up during the login; is it set to KERBEROS?"));
                }
                Err(e) => return Err(e),
            };
            match status {
                SASL_OK | SASL_COMPLETE => {}
                SASL_BAD | SASL_ERROR => return Err(Error::Auth(server_text(payload).into())),
                _ => return Err(Error::Protocol("the server does not speak SASL; is it set to NOSASL?")),
            }
            if status == SASL_COMPLETE && ctx.is_complete() {
                return Ok(());
            }
            let theirs = payload.to_vec();
            let reply = if ctx.is_complete() {
                ctx.sasl_layer(&theirs, "").map_err(kerr)?
            } else {
                ctx.step(&theirs).map_err(kerr)?
            };
            self.io.wbuf.clear();
            self.sasl_send(SASL_OK, &reply)?;
            self.io.flush().await?;
        }
        Err(Error::Protocol("the Kerberos login did not finish"))
    }

    #[cfg(not(feature = "gssapi"))]
    async fn sasl_gssapi(&mut self, _: &Config) -> Result<()> {
        Err(Error::Kerberos("auth=KERBEROS needs the gssapi feature".into()))
    }

    /// Appends one SASL message to the write buffer.
    #[cfg(feature = "gssapi")]
    fn sasl_send(&mut self, status: u8, payload: &[u8]) -> Result<()> {
        let n = u32::try_from(payload.len()).map_err(|_| Error::Protocol("a SASL token over 4 GiB"))?;
        let w = &mut self.io.wbuf;
        w.push(status);
        w.extend_from_slice(&n.to_be_bytes());
        w.extend_from_slice(payload);
        Ok(())
    }

    async fn open_session(&mut self, config: &Config) -> Result<()> {
        self.io.wbuf.clear();
        let at = self.call("OpenSession");
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.field(I32, 1);
        w.i32(PROTOCOL_V8);
        if config.auth == Auth::Plain || !config.user.is_empty() {
            let (user, password) = login(config);
            w.field(STRING, 2);
            w.bytes(user.as_bytes())?;
            w.field(STRING, 3);
            w.bytes(password.as_bytes())?;
        }
        let n = config.settings.len() + usize::from(!config.database.is_empty());
        if n > 0 {
            w.field(MAP, 4);
            w.map(STRING, STRING, n)?;
            if !config.database.is_empty() {
                w.bytes(b"use:database")?;
                w.bytes(config.database.as_bytes())?;
            }
            for (k, v) in &config.settings {
                joined(&mut w, b"set:hiveconf:", k.as_bytes())?;
                w.bytes(v.as_bytes())?;
            }
        }
        self.end_call(at)?;
        self.io.flush().await?;
        let seq = self.read_seq;
        let Self { io, session, .. } = self;
        let (err, protocol) = io.read(|m| reply(m, "OpenSession", seq, |r| open_session_resp(r, session))).await?;
        self.read_seq = seq.wrapping_add(1);
        if let Some(e) = err {
            return Err(e);
        }
        if protocol < PROTOCOL_V6 {
            return Err(Error::Protocol("the server speaks a protocol from before results by column"));
        }
        self.protocol = protocol;
        Ok(())
    }

    /// Starts a call in `wbuf`: the frame's room, the message header and
    /// the request's field. Returns where it starts.
    fn call(&mut self, method: &str) -> usize {
        let at = self.io.start();
        self.seq = self.seq.wrapping_add(1);
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.message(method, CALL, self.seq);
        w.field(STRUCT, 1);
        at
    }

    /// Ends the call started at `at`: the request's and the arguments'
    /// STOPs, and the frame's length.
    fn end_call(&mut self, at: usize) -> Result<()> {
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.stop();
        w.stop();
        self.io.end(at)
    }

    /// Writes the session handle as field 1 of a request.
    fn put_session(&mut self) {
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.field(STRUCT, 1);
        w.buf.extend_from_slice(&self.session);
    }

    /// Writes the operation handle as field 1 of a request.
    fn put_op(&mut self) {
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.field(STRUCT, 1);
        w.buf.extend_from_slice(&self.op);
    }

    /// Starts a write: checks the connection and, if an operation is open,
    /// writes its closing first. Returns whether it did.
    fn begin(&mut self) -> Result<bool> {
        self.check()?;
        self.io.wbuf.clear();
        self.io.trim();
        if !self.op_open {
            return Ok(false);
        }
        let at = self.call("CloseOperation");
        self.put_op();
        self.end_call(at)?;
        Ok(true)
    }

    /// Sends what `begin` and the calls after it wrote, and reads the
    /// replies owed from before them.
    async fn send(&mut self, closing: bool) -> Result<()> {
        if closing {
            self.op_open = false;
            self.closes += 1;
        }
        if let Err(e) = self.io.flush().await {
            return Err(self.fatal(e));
        }
        if let Err(e) = self.settle().await {
            return Err(self.fatal(e));
        }
        Ok(())
    }

    /// Reads the replies owed: fetches no one read, then closes.
    pub(crate) async fn settle(&mut self) -> Result<()> {
        while self.owed > 0 {
            self.read_status("FetchResults").await?;
            self.owed -= 1;
        }
        while self.closes > 0 {
            self.read_status("CloseOperation").await?;
            self.closes -= 1;
        }
        Ok(())
    }

    /// Reads a reply whose status is all that matters, returning the
    /// server's error if it reported one.
    async fn read_status(&mut self, method: &str) -> Result<Option<Error>> {
        let seq = self.read_seq;
        let err = self.io.read(|m| reply(m, method, seq, status_resp)).await?;
        self.read_seq = seq.wrapping_add(1);
        Ok(err)
    }

    /// Reads an operation's handle, keeping it; returns whether it has
    /// results.
    async fn read_op(&mut self, method: &str) -> Result<bool> {
        let seq = self.read_seq;
        let Self { io, op, .. } = self;
        let r = io.read(|m| reply(m, method, seq, |r| operation_resp(r, op))).await;
        let (err, has_rows) = r.map_err(|e| self.fatal(e))?;
        self.read_seq = seq.wrapping_add(1);
        if let Some(e) = err {
            return Err(e);
        }
        self.op_open = true;
        Ok(has_rows)
    }

    /// Runs a statement and keeps its operation open.
    async fn operate<F>(&mut self, method: &'static str, req: F) -> Result<bool>
    where
        F: FnOnce(&mut Writer<'_>) -> Result<()>,
    {
        let seq = self.seq;
        self.pending = false;
        let closing = self.begin()?;
        let at = self.call(method);
        self.put_session();
        let written = req(&mut Writer { buf: &mut self.io.wbuf }).and_then(|()| self.end_call(at));
        if let Err(e) = written {
            // Nothing was sent: the calls written are forgotten.
            self.seq = seq;
            return Err(e);
        }
        self.send(closing).await?;
        self.ncols = 0;
        self.batch.clear();
        self.read_op(method).await
    }

    async fn statement<P: Params + ?Sized>(&mut self, sql: &str, params: &P, run_async: bool) -> Result<bool> {
        let timeout = self.query_timeout;
        self.operate("ExecuteStatement", |w| {
            w.field(STRING, 2);
            let len_at = w.buf.len();
            w.i32(0);
            bind(w.buf, sql, params)?;
            let n = w.buf.len() - len_at - 4;
            let n = i32::try_from(n).map_err(|_| Error::Usage("a statement over 2 GiB"))?;
            if let Some(h) = w.buf.get_mut(len_at..len_at + 4) {
                h.copy_from_slice(&n.to_be_bytes());
            }
            // Without run_async, the statement runs to its end before the
            // server replies: no status to poll.
            w.field(BOOL, 4);
            w.bool(run_async);
            if timeout > 0 {
                w.field(I64, 5);
                w.i64(timeout);
            }
            Ok(())
        })
        .await
    }

    /// Runs a statement whose rows, if any, are not wanted.
    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        self.statement(sql, params, false).await.map(|_| ())
    }

    /// Starts a statement and returns once the server has it, not once it
    /// has run: see [`Core::poll`], [`Core::wait`], [`Core::cancel`] and
    /// [`Core::results`].
    pub(crate) async fn submit<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
        self.has_rows = self.statement(sql, params, true).await?;
        self.pending = true;
        Ok(())
    }

    fn need_op(&mut self) -> Result<()> {
        self.check()?;
        if !self.op_open {
            return Err(Error::Usage("no statement is open: call submit first"));
        }
        Ok(())
    }

    /// Asks where the open statement stands. Hive holds the call until the
    /// statement finishes or its long-polling timeout passes
    /// (`hive.server2.long.polling.timeout`, 5 seconds by default). A
    /// statement that failed returns its error.
    pub(crate) async fn poll(&mut self) -> Result<OpStatus> {
        self.need_op()?;
        self.io.wbuf.clear();
        self.io.trim();
        let at = self.call("GetOperationStatus");
        self.put_op();
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.field(BOOL, 2);
        w.bool(true);
        self.end_call(at)?;
        self.send(false).await?;
        let seq = self.read_seq;
        let r = self.io.read(|m| reply(m, "GetOperationStatus", seq, op_status_resp)).await;
        let (err, st, rows) = r.map_err(|e| self.fatal(e))?;
        self.read_seq = seq.wrapping_add(1);
        if let Some(e) = err {
            self.pending = false;
            return Err(e);
        }
        if !st.state.is_running() {
            self.pending = false;
            if let Some(rows) = rows {
                self.has_rows = rows;
            }
        }
        Ok(st)
    }

    /// Polls until the open statement is done, calling `progress` with each
    /// status. A cancelled statement or one past its query timeout is an
    /// error.
    pub(crate) async fn wait<F: FnMut(&OpStatus)>(&mut self, mut progress: F) -> Result<()> {
        let mut pause = Duration::from_millis(5);
        loop {
            let started = Instant::now();
            let st = self.poll().await?;
            progress(&st);
            match st.state {
                OpState::Finished => return Ok(()),
                OpState::Canceled => return Err(stopped("HY008", "the statement was cancelled")),
                OpState::TimedOut => return Err(stopped("HYT00", "the statement ran past its query timeout")),
                OpState::Closed => return Err(stopped("HY010", "the statement was closed")),
                OpState::Error | OpState::Unknown => {
                    return Err(stopped("HY000", "the statement ended in a state the server does not name"));
                }
                _ => {}
            }
            // A server that answers at once (no long polling) is asked
            // again after a pause that grows to a second.
            if started.elapsed() < Duration::from_millis(50) {
                S::sleep(pause).await;
                pause = (pause * 2).min(Duration::from_secs(1));
            }
        }
    }

    /// Cancels the open statement.
    pub(crate) async fn cancel(&mut self) -> Result<()> {
        self.need_op()?;
        self.io.wbuf.clear();
        self.io.trim();
        let at = self.call("CancelOperation");
        self.put_op();
        self.end_call(at)?;
        self.send(false).await?;
        self.pending = false;
        match self.read_status("CancelOperation").await {
            Ok(None) => Ok(()),
            // The statement ended before the cancel reached it: nothing to
            // stop, and its end stands.
            Ok(Some(Error::Db(e))) if e.message.contains("state transition from") => Ok(()),
            Ok(Some(e)) => Err(e),
            Err(e) => Err(self.fatal(e)),
        }
    }

    /// The rows of the statement `submit` started, once it is done
    /// ([`Core::wait`] waits for it).
    pub(crate) async fn results(&mut self) -> Result<RawRows<'_, S>> {
        self.need_op()?;
        if self.pending {
            self.wait(|_| {}).await?;
        }
        let has_rows = self.has_rows;
        self.has_rows = false;
        self.open_rows(has_rows).await
    }

    /// Reads the server's log of the open statement, calling `f` with each
    /// line written since the last call (`hive.server2.logging.operation.enabled`).
    /// Returns how many lines there were.
    pub(crate) async fn logs<F: FnMut(&str)>(&mut self, mut f: F) -> Result<u64> {
        self.need_op()?;
        if self.owed > 0 {
            return Err(Error::Usage("a statement's logs are read before its rows"));
        }
        let mut n = 0;
        loop {
            self.io.wbuf.clear();
            self.io.trim();
            let at = self.call("FetchResults");
            self.put_op();
            let mut w = Writer { buf: &mut self.io.wbuf };
            w.field(I32, 2);
            w.i32(0); // FETCH_NEXT
            w.field(I64, 3);
            w.i64(i64::from(self.fetch_size));
            w.field(I16, 4);
            w.i16(1); // the log
            self.end_call(at)?;
            self.send(false).await?;
            let seq = self.read_seq;
            let Self { io, batch, .. } = self;
            let limit = io.max_message();
            let r = io.read(|m| reply(m, "FetchResults", seq, |r| fetch_resp(r, m, 1, batch, limit))).await;
            let err = r.map_err(|e| self.fatal(e))?;
            self.read_seq = seq.wrapping_add(1);
            if let Some(e) = err {
                self.batch.clear();
                return Err(e);
            }
            let rows = self.batch.rows;
            if rows == 0 {
                return Ok(n);
            }
            let msg = self.batch.bytes(self.io.message());
            for row in 0..rows {
                f(log_line(msg, &self.batch, row));
            }
            n += rows as u64;
            self.batch.clear();
        }
    }

    /// Runs a query: the statement, then its columns and first two
    /// batches asked for in one write, the first read.
    pub(crate) async fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<RawRows<'_, S>> {
        let has_rows = self.statement(sql, params, false).await?;
        self.open_rows(has_rows).await
    }

    /// A metadata call: its operation and rows.
    pub(crate) async fn metadata<F>(&mut self, method: &'static str, req: F) -> Result<RawRows<'_, S>>
    where
        F: FnOnce(&mut Writer<'_>) -> Result<()>,
    {
        let has_rows = self.operate(method, req).await?;
        self.open_rows(has_rows).await
    }

    /// GetSchemas: the databases whose names match a pattern.
    pub(crate) async fn schemas(&mut self, schema: &str) -> Result<RawRows<'_, S>> {
        self.metadata("GetSchemas", |w| pattern(w, 3, schema)).await
    }

    /// GetTables: the tables and views whose names match.
    pub(crate) async fn tables(&mut self, schema: &str, table: &str, types: &[&str]) -> Result<RawRows<'_, S>> {
        self.metadata("GetTables", |w| {
            pattern(w, 3, schema)?;
            pattern(w, 4, table)?;
            if !types.is_empty() {
                w.field(LIST, 5);
                w.list(STRING, types.len())?;
                for t in types {
                    w.bytes(t.as_bytes())?;
                }
            }
            Ok(())
        })
        .await
    }

    /// GetColumns: the columns whose names match.
    pub(crate) async fn table_columns(&mut self, schema: &str, table: &str, column: &str) -> Result<RawRows<'_, S>> {
        self.metadata("GetColumns", |w| {
            pattern(w, 3, schema)?;
            pattern(w, 4, table)?;
            pattern(w, 5, column)
        })
        .await
    }

    async fn open_rows(&mut self, has_rows: bool) -> Result<RawRows<'_, S>> {
        if !has_rows {
            return Ok(RawRows { core: self, row: 0, done: true, count: 0 });
        }
        self.io.wbuf.clear();
        let at = self.call("GetResultSetMetadata");
        self.put_op();
        self.end_call(at)?;
        self.write_fetch()?;
        self.write_fetch()?;
        if let Err(e) = self.io.flush().await {
            return Err(self.fatal(e));
        }
        self.owed = 2;
        let seq = self.read_seq;
        let Self { io, cols, ncols, .. } = self;
        let r = io.read(|m| reply(m, "GetResultSetMetadata", seq, |r| metadata_resp(r, cols, ncols))).await;
        let err = r.map_err(|e| self.fatal(e))?;
        self.read_seq = seq.wrapping_add(1);
        if let Some(e) = err {
            return Err(e);
        }
        self.fetch().await?;
        let done = self.batch.rows == 0;
        Ok(RawRows { core: self, row: 0, done, count: 0 })
    }

    fn write_fetch(&mut self) -> Result<()> {
        let at = self.call("FetchResults");
        self.put_op();
        let mut w = Writer { buf: &mut self.io.wbuf };
        w.field(I32, 2);
        w.i32(0); // FETCH_NEXT
        w.field(I64, 3);
        w.i64(i64::from(self.fetch_size));
        self.end_call(at)
    }

    /// Reads the next batch, asking for it if it was not asked for, and
    /// asks for the one after while its rows are read.
    async fn fetch(&mut self) -> Result<()> {
        self.check()?;
        if self.owed == 0 {
            self.io.wbuf.clear();
            self.write_fetch()?;
            if let Err(e) = self.io.flush().await {
                return Err(self.fatal(e));
            }
            self.owed = 1;
        }
        let seq = self.read_seq;
        let Self { io, batch, ncols, .. } = self;
        let ncols = *ncols;
        let limit = io.max_message();
        let r = io.read(|m| reply(m, "FetchResults", seq, |r| fetch_resp(r, m, ncols, batch, limit))).await;
        let err = r.map_err(|e| self.fatal(e))?;
        self.read_seq = seq.wrapping_add(1);
        self.owed -= 1;
        if let Some(e) = err {
            self.batch.clear();
            return Err(e);
        }
        if self.batch.rows > 0 && self.owed == 0 {
            // The next batch is made while this one is read.
            self.io.wbuf.clear();
            self.write_fetch()?;
            if let Err(e) = self.io.flush().await {
                return Err(self.fatal(e));
            }
            self.owed = 1;
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn columns(&self) -> &[Column] {
        self.cols.get(..self.ncols).unwrap_or_default()
    }

    #[inline]
    pub(crate) fn row(&self, row: usize) -> Row<'_> {
        Row { buf: self.batch.bytes(self.io.message()), cols: self.columns(), batch: &self.batch, row }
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

    /// GetInfo for each type, in one write; `out` gets the values, joined
    /// by spaces.
    async fn info(&mut self, types: &[i32], mut out: Option<&mut String>) -> Result<()> {
        let closing = self.begin()?;
        for &t in types {
            let at = self.call("GetInfo");
            self.put_session();
            let mut w = Writer { buf: &mut self.io.wbuf };
            w.field(I32, 2);
            w.i32(t);
            self.end_call(at)?;
        }
        self.send(closing).await?;
        let mut first = Ok(());
        for _ in types {
            let seq = self.read_seq;
            let r = self.io.read(|m| reply(m, "GetInfo", seq, |r| info_resp(r, m))).await;
            let (err, (s, e)) = r.map_err(|e| self.fatal(e))?;
            self.read_seq = seq.wrapping_add(1);
            match err {
                Some(err) if first.is_ok() => first = Err(err),
                Some(_) => {}
                None => {
                    if let Some(out) = out.as_deref_mut() {
                        let v = self.io.message().get(s..e).unwrap_or_default();
                        let v = String::from_utf8_lossy(v);
                        let v = v.trim();
                        if !out.is_empty() && !v.is_empty() {
                            out.push(' ');
                        }
                        out.push_str(v);
                    }
                }
            }
        }
        first
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.info(&[INFO_DBMS_NAME], None).await
    }

    pub(crate) async fn server_version(&mut self) -> Result<String> {
        let mut s = String::new();
        self.info(&[INFO_DBMS_NAME, INFO_DBMS_VER], Some(&mut s)).await?;
        Ok(s)
    }

    pub(crate) fn protocol_version(&self) -> i32 {
        self.protocol + 1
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

    /// Whether replies are owed: a fetch asked for ahead that no one read.
    pub(crate) fn owes(&self) -> bool {
        self.owed > 0 || self.closes > 0
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        // A reply owed is waiting on the socket, so the socket cannot show
        // a hang-up; the next call reads it, or finds the hang-up.
        if self.is_closed() || (!self.owes() && !self.io.stream.idle_ok()) {
            self.close_now();
        }
        !self.broken
    }

    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.io.shutdown();
    }

    /// Writes the closing of the operation, if one is open, and of the
    /// session. Returns how many replies they owe, or `None` if there is
    /// nothing to close.
    fn write_close(&mut self) -> Option<u8> {
        if self.is_closed() || self.session.is_empty() {
            return None;
        }
        self.io.wbuf.clear();
        let mut n = 1;
        if self.op_open {
            let at = self.call("CloseOperation");
            self.put_op();
            self.end_call(at).ok()?;
            n += 1;
        }
        let at = self.call("CloseSession");
        self.put_session();
        self.end_call(at).ok()?;
        Some(n)
    }

    /// Closes the session, waiting a few seconds at most, and the
    /// connection.
    pub(crate) async fn close(&mut self) {
        if let Some(n) = self.write_close() {
            let _ = self.io.stream.set_timeout(Some(CLOSE_TIMEOUT));
            self.io.deadline = Instant::now().checked_add(CLOSE_TIMEOUT);
            let _ = async {
                self.io.flush().await?;
                self.settle().await?;
                for _ in 0..n {
                    let seq = self.read_seq;
                    self.io.read(|m| reply(m, "", seq, status_resp)).await?;
                    self.read_seq = seq.wrapping_add(1);
                }
                Ok::<(), Error>(())
            }
            .await;
        }
        self.close_now();
    }

    /// Closes the session if the socket takes the calls at once, so a
    /// dropped connection does not leave it on the server, and closes.
    pub(crate) fn drop_close(&mut self) {
        if self.write_close().is_some() {
            let _ = dbio_core::transport::poll_once(self.io.flush());
        }
        self.close_now();
    }
}

/// The user and password logged in with: with neither, `anonymous` for
/// both, since SASL PLAIN takes no empty password.
fn login(config: &Config) -> (&str, &str) {
    if config.user.is_empty() && config.password.is_empty() {
        return ("anonymous", "anonymous");
    }
    let user = if config.user.is_empty() { "anonymous" } else { config.user.as_str() };
    (user, &config.password)
}

/// A query's rows, read batch by batch.
pub(crate) struct RawRows<'c, S> {
    pub(crate) core: &'c mut Core<S>,
    row: usize,
    done: bool,
    pub(crate) count: u64,
}

impl<'c, S: Connect> RawRows<'c, S> {
    /// Takes up rows read part-way: the next row of the batch in hand is
    /// `row`, and `done` once the last batch came.
    pub(crate) fn resume(core: &'c mut Core<S>, (row, done): (usize, bool)) -> Self {
        RawRows { core, row, done, count: 0 }
    }

    /// Where the rows stand, for [`RawRows::resume`].
    pub(crate) fn state(&self) -> (usize, bool) {
        (self.row, self.done)
    }

    /// Whether a row of the batch in hand is left.
    #[inline]
    pub(crate) fn ready(&self) -> bool {
        self.row < self.core.batch.rows
    }

    /// The next row of the batch in hand, which [`RawRows::ready`] said
    /// there is.
    #[inline]
    pub(crate) fn take(&mut self) -> Row<'_> {
        let r = self.row;
        self.row += 1;
        self.count += 1;
        self.core.row(r)
    }

    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        if self.more().await? { Ok(Some(self.take())) } else { Ok(None) }
    }

    /// Whether a row is left, fetching the next batch if the one in hand
    /// is read.
    pub(crate) async fn more(&mut self) -> Result<bool> {
        loop {
            if self.ready() {
                return Ok(true);
            }
            if self.done {
                return Ok(false);
            }
            // The end is a batch with no rows: Hive's hasMoreRows is false
            // even with rows to come.
            match self.core.fetch().await {
                Ok(()) => {
                    self.row = 0;
                    self.done = self.core.batch.rows == 0;
                }
                Err(e) => {
                    self.done = true;
                    self.core.batch.clear();
                    return Err(e);
                }
            }
        }
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.core.columns()
    }

    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        Ok(self.count)
    }
}

// ---- writing --------------------------------------------------------------------

/// Writes an optional string field, left out if empty.
fn pattern(w: &mut Writer<'_>, id: i16, s: &str) -> Result<()> {
    if !s.is_empty() {
        w.field(STRING, id);
        w.bytes(s.as_bytes())?;
    }
    Ok(())
}

/// Writes a string of two parts.
fn joined(w: &mut Writer<'_>, a: &[u8], b: &[u8]) -> Result<()> {
    let n = i32::try_from(a.len() + b.len()).map_err(|_| Error::Usage("a setting over 2 GiB"))?;
    w.i32(n);
    w.buf.extend_from_slice(a);
    w.buf.extend_from_slice(b);
    Ok(())
}

// ---- reading --------------------------------------------------------------------

/// The offset of what `r` has left in `all`.
#[inline]
fn at(all: &[u8], r: &Reader<'_>) -> u32 {
    (all.len() - r.buf.len()) as u32
}

/// Reads a reply: its header, then its result struct, whose success field
/// `body` reads. Returns what `body` read and the message's length.
fn reply<'a, T>(
    msg: &'a [u8],
    method: &str,
    seq: i32,
    mut body: impl FnMut(&mut Reader<'a>) -> Result<T>,
) -> Result<(T, usize)> {
    let mut r = Reader::new(msg);
    let v = r.i32()? as u32;
    if v & 0xFFFF_0000 != VERSION_1 {
        return Err(Error::Protocol("a reply in another Thrift protocol"));
    }
    let kind = (v & 0xFF) as u8;
    let name = r.bytes()?;
    let s = r.i32()?;
    if kind == EXCEPTION {
        // TApplicationException{1: message, 2: type}.
        let mut text = &[][..];
        while let Some((k, id)) = r.field()? {
            if id == 1 && k == STRING {
                text = r.bytes()?;
            } else {
                r.skip(k, 1)?;
            }
        }
        return Err(Error::Application(server_text(text).into()));
    }
    if kind != REPLY {
        return Err(Error::Protocol("a message that is not a reply"));
    }
    if (!method.is_empty() && name != method.as_bytes()) || s != seq {
        return Err(Error::Protocol("a reply to another call"));
    }
    let mut out = None;
    while let Some((k, id)) = r.field()? {
        if id == 0 && k == STRUCT && out.is_none() {
            out = Some(body(&mut r)?);
        } else {
            r.skip(k, 1)?;
        }
    }
    let out = out.ok_or(Error::Protocol("a reply without a result"))?;
    Ok((out, msg.len() - r.buf.len()))
}

/// Reads a TStatus: the server's error if it reports one.
fn status(r: &mut Reader<'_>) -> Result<Option<Error>> {
    let (mut code, mut state, mut ecode, mut text) = (0, &[][..], 0, &[][..]);
    while let Some((k, id)) = r.field()? {
        match (id, k) {
            (1, I32) => code = r.i32()?,
            (3, STRING) => state = r.bytes()?,
            (4, I32) => ecode = r.i32()?,
            (5, STRING) => text = r.bytes()?,
            _ => r.skip(k, 2)?,
        }
    }
    // SUCCESS, SUCCESS_WITH_INFO and STILL_EXECUTING.
    if (0..=2).contains(&code) {
        return Ok(None);
    }
    let mut message = server_text(text);
    if message.is_empty() && code == 4 {
        message.push_str("invalid handle");
    }
    Ok(Some(Error::Db(Box::new(DbError { sql_state: server_text(state), code: ecode, message }))))
}

/// The fields of a response, its status first among them: calls `f` with
/// each other field, and returns the server's error, if any.
fn fields<'a>(r: &mut Reader<'a>, mut f: impl FnMut(&mut Reader<'a>, u8, i16) -> Result<()>) -> Result<Option<Error>> {
    let mut st = None;
    while let Some((k, id)) = r.field()? {
        if id == 1 && k == STRUCT && st.is_none() {
            st = Some(status(r)?);
        } else {
            f(r, k, id)?;
        }
    }
    st.ok_or(Error::Protocol("a reply without a status"))
}

fn status_resp(r: &mut Reader<'_>) -> Result<Option<Error>> {
    fields(r, |r, k, _| r.skip(k, 2))
}

fn open_session_resp(r: &mut Reader<'_>, session: &mut Vec<u8>) -> Result<(Option<Error>, i32)> {
    session.clear();
    let mut protocol = 0;
    let err = fields(r, |r, k, id| {
        match (id, k) {
            (2, I32) => protocol = r.i32()?,
            (3, STRUCT) => session.extend_from_slice(r.struct_bytes(2)?),
            _ => r.skip(k, 2)?,
        }
        Ok(())
    })?;
    if err.is_none() && session.len() < 2 {
        return Err(Error::Protocol("a session opened without a handle"));
    }
    Ok((err, protocol))
}

/// An operation's handle: kept whole, and whether it has results.
fn operation_resp(r: &mut Reader<'_>, op: &mut Vec<u8>) -> Result<(Option<Error>, bool)> {
    op.clear();
    let mut has_rows = None;
    let err = fields(r, |r, k, id| {
        if (id, k) == (2, STRUCT) {
            let b = r.struct_bytes(2)?;
            op.extend_from_slice(b);
            let mut h = Reader::new(b);
            let mut rows = false;
            while let Some((k, id)) = h.field()? {
                if (id, k) == (3, BOOL) {
                    rows = h.u8()? != 0;
                } else {
                    h.skip(k, 3)?;
                }
            }
            has_rows = Some(rows);
        } else {
            r.skip(k, 2)?;
        }
        Ok(())
    })?;
    match (err, has_rows) {
        (Some(e), _) => Ok((Some(e), false)),
        (None, Some(rows)) => Ok((None, rows)),
        (None, None) => Err(Error::Protocol("a reply without an operation handle")),
    }
}

/// An error for a statement that stopped short.
fn stopped(sql_state: &str, message: &str) -> Error {
    Error::Db(Box::new(DbError { sql_state: sql_state.into(), code: 0, message: message.into() }))
}

/// The text of a log batch's row: its one column's string.
fn log_line<'a>(msg: &'a [u8], batch: &Batch, row: usize) -> &'a str {
    let Some(col) = batch.cols.first() else { return "" };
    let Some(&off) = batch.offs.get(col.offs as usize + row) else { return "" };
    let mut r = Reader::new(msg.get(off as usize..).unwrap_or_default());
    let b = r.bytes().unwrap_or_default();
    std::str::from_utf8(b).unwrap_or_default()
}

/// TGetOperationStatusResp: the state, the error of a statement that
/// failed, its progress, and whether it has rows.
fn op_status_resp(r: &mut Reader<'_>) -> Result<(Option<Error>, OpStatus, Option<bool>)> {
    let mut st = OpStatus { state: OpState::Unknown, progress: None, rows_modified: None };
    let (mut state, mut sql_state, mut code, mut text, mut rows) = (None, &[][..], 0, &[][..], None);
    let err = fields(r, |r, k, id| {
        match (id, k) {
            (2, I32) => state = Some(r.i32()?),
            (3, STRING) => sql_state = r.bytes()?,
            (4, I32) => code = r.i32()?,
            (5, STRING) => text = r.bytes()?,
            (9, BOOL) => rows = Some(r.u8()? != 0),
            (10, STRUCT) => {
                while let Some((k, id)) = r.field()? {
                    if (id, k) == (3, DOUBLE) {
                        let p = r.f64()?;
                        st.progress = p.is_finite().then_some(p.clamp(0.0, 1.0));
                    } else {
                        r.skip(k, 3)?;
                    }
                }
            }
            (11, I64) => st.rows_modified = Some(r.i64()?).filter(|&n| n >= 0),
            _ => r.skip(k, 2)?,
        }
        Ok(())
    })?;
    if err.is_some() {
        return Ok((err, st, rows));
    }
    let state = state.ok_or(Error::Protocol("a status without a state"))?;
    st.state = OpState::from_i32(state);
    if st.state == OpState::Error {
        let mut message = server_text(text);
        if message.is_empty() {
            message.push_str("the statement failed");
        }
        let e = Error::Db(Box::new(DbError { sql_state: server_text(sql_state), code, message }));
        return Ok((Some(e), st, rows));
    }
    Ok((None, st, rows))
}

/// A TGetInfoValue's string: where it lies in `all`.
fn info_resp(r: &mut Reader<'_>, all: &[u8]) -> Result<(Option<Error>, (usize, usize))> {
    let mut span = (0, 0);
    let err = fields(r, |r, k, id| {
        if (id, k) == (2, STRUCT) {
            while let Some((k, id)) = r.field()? {
                if (id, k) == (1, STRING) {
                    let s = at(all, r) as usize + 4;
                    let b = r.bytes()?;
                    span = (s, s + b.len());
                } else {
                    r.skip(k, 3)?;
                }
            }
        } else {
            r.skip(k, 2)?;
        }
        Ok(())
    })?;
    Ok((err, span))
}

/// GetResultSetMetadata's TTableSchema, into the columns.
fn metadata_resp(r: &mut Reader<'_>, cols: &mut Vec<Column>, ncols: &mut usize) -> Result<Option<Error>> {
    *ncols = 0;
    fields(r, |r, k, id| {
        if (id, k) != (2, STRUCT) {
            return r.skip(k, 2);
        }
        while let Some((k, id)) = r.field()? {
            if (id, k) != (1, LIST) {
                r.skip(k, 3)?;
                continue;
            }
            let (e, n) = r.list()?;
            if n > 0 && e != STRUCT {
                return Err(Error::Protocol("column descriptions that are not structs"));
            }
            for _ in 0..n {
                if cols.len() <= *ncols {
                    cols.push(Column::default());
                }
                let col = cols.get_mut(*ncols).ok_or(Error::Protocol("too many columns"))?;
                column_desc(r, col)?;
                *ncols += 1;
            }
        }
        Ok(())
    })
}

fn utf8(b: &[u8]) -> Result<&str> {
    std::str::from_utf8(b).map_err(|_| Error::Protocol("a name not in UTF-8"))
}

/// TColumnDesc{1: name, 2: TTypeDesc, 3: position, 4: comment}.
fn column_desc(r: &mut Reader<'_>, col: &mut Column) -> Result<()> {
    col.name.clear();
    col.type_name.clear();
    col.comment.clear();
    col.type_id = -1;
    while let Some((k, id)) = r.field()? {
        match (id, k) {
            (1, STRING) => col.name.push_str(utf8(r.bytes()?)?),
            (2, STRUCT) => {
                // TTypeDesc{1: list<TTypeEntry>}: the first entry is the
                // column's type.
                while let Some((k, id)) = r.field()? {
                    if (id, k) != (1, LIST) {
                        r.skip(k, 5)?;
                        continue;
                    }
                    let (e, n) = r.list()?;
                    if n > 0 && e != STRUCT {
                        return Err(Error::Protocol("type entries that are not structs"));
                    }
                    for i in 0..n {
                        if i == 0 && col.type_id < 0 {
                            type_entry(r, col)?;
                        } else {
                            r.skip(STRUCT, 5)?;
                        }
                    }
                }
            }
            (4, STRING) => col.comment.push_str(&String::from_utf8_lossy(r.bytes()?)),
            _ => r.skip(k, 4)?,
        }
    }
    if col.type_id < 0 {
        return Err(Error::Protocol("a column with no type"));
    }
    Ok(())
}

/// TTypeEntry: a union of primitive, array, map, struct, union and
/// user-defined entries.
fn type_entry(r: &mut Reader<'_>, col: &mut Column) -> Result<()> {
    while let Some((k, id)) = r.field()? {
        match (id, k) {
            (1, STRUCT) => {
                let (mut tid, mut precision, mut scale, mut length) = (-1, None, None, None);
                while let Some((k, id)) = r.field()? {
                    match (id, k) {
                        (1, I32) => tid = r.i32()?,
                        (2, STRUCT) => qualifiers(r, &mut precision, &mut scale, &mut length)?,
                        _ => r.skip(k, 7)?,
                    }
                }
                if tid < 0 {
                    return Err(Error::Protocol("a primitive type with no id"));
                }
                col.type_id = tid;
                match TYPE_NAMES.get(tid as usize) {
                    Some(n) => col.type_name.push_str(n),
                    None => {
                        let _ = write!(col.type_name, "TYPE_{tid}");
                    }
                }
                match (tid, precision, length) {
                    (type_id::DECIMAL, Some(p), _) => {
                        let _ = write!(col.type_name, "({p},{})", scale.unwrap_or(0));
                    }
                    (type_id::VARCHAR | type_id::CHAR, _, Some(n)) => {
                        let _ = write!(col.type_name, "({n})");
                    }
                    _ => {}
                }
            }
            (2..=5, STRUCT) => {
                col.type_id = type_id::ARRAY + i32::from(id) - 2;
                col.type_name.push_str(match id {
                    2 => "ARRAY",
                    3 => "MAP",
                    4 => "STRUCT",
                    _ => "UNIONTYPE",
                });
                r.skip(STRUCT, 7)?;
            }
            (6, STRUCT) => {
                col.type_id = type_id::USER_DEFINED;
                while let Some((k, id)) = r.field()? {
                    if (id, k) == (1, STRING) {
                        col.type_name.push_str(&String::from_utf8_lossy(r.bytes()?));
                    } else {
                        r.skip(k, 8)?;
                    }
                }
            }
            _ => r.skip(k, 6)?,
        }
    }
    Ok(())
}

/// TTypeQualifiers{1: map<string, TTypeQualifierValue{1: i32, 2: string}>}.
fn qualifiers(
    r: &mut Reader<'_>,
    precision: &mut Option<i32>,
    scale: &mut Option<i32>,
    length: &mut Option<i32>,
) -> Result<()> {
    while let Some((k, id)) = r.field()? {
        if (id, k) != (1, MAP) {
            r.skip(k, 8)?;
            continue;
        }
        let (kt, vt, n) = r.map()?;
        if n > 0 && (kt != STRING || vt != STRUCT) {
            return Err(Error::Protocol("type qualifiers of the wrong types"));
        }
        for _ in 0..n {
            let key = r.bytes()?;
            let mut v = None;
            while let Some((k, id)) = r.field()? {
                match (id, k) {
                    (1, I32) => v = Some(r.i32()?),
                    (2, STRING) => v = std::str::from_utf8(r.bytes()?).ok().and_then(|s| s.trim().parse().ok()),
                    _ => r.skip(k, 10)?,
                }
            }
            match key {
                b"precision" => *precision = v,
                b"scale" => *scale = v,
                b"characterMaximumLength" => *length = v,
                _ => {}
            }
        }
    }
    Ok(())
}

/// FetchResults: its TRowSet's columns, where they lie in `all`.
fn fetch_resp(r: &mut Reader<'_>, all: &[u8], ncols: usize, batch: &mut Batch, limit: usize) -> Result<Option<Error>> {
    batch.clear();
    let err = fields(r, |r, k, id| {
        if (id, k) != (3, STRUCT) {
            return r.skip(k, 2);
        }
        while let Some((k, id)) = r.field()? {
            match (id, k) {
                (2, LIST) => {
                    let (_, n) = r.list()?;
                    if n > 0 {
                        return Err(Error::Protocol("results by row, not by column"));
                    }
                }
                (3, LIST) => {
                    let (e, n) = r.list()?;
                    if n > 0 && e != STRUCT {
                        return Err(Error::Protocol("columns that are not structs"));
                    }
                    for _ in 0..n {
                        column(all, r, batch)?;
                    }
                }
                (4, STRING) => {
                    // The columns serialized in the server's tasks: compact
                    // Thrift, written out again in the binary protocol.
                    let b = r.bytes()?;
                    if !b.is_empty() {
                        if !batch.cols.is_empty() {
                            return Err(Error::Protocol("a batch with columns of both forms"));
                        }
                        let mut compact = std::mem::take(&mut batch.compact);
                        let done = crate::compact::transcode(b, &mut compact, limit).and_then(|()| {
                            let mut c = Reader::new(&compact);
                            while !c.buf.is_empty() {
                                column(&compact, &mut c, batch)?;
                            }
                            Ok(())
                        });
                        batch.compact = compact;
                        done?;
                        batch.transcoded = true;
                    }
                }
                _ => r.skip(k, 3)?,
            }
        }
        Ok(())
    })?;
    if err.is_none() && batch.rows > 0 && batch.cols.len() != ncols {
        return Err(Error::Protocol("a batch whose columns are not the result's"));
    }
    Ok(err)
}

/// A TColumn: a union of typed columns.
fn column(all: &[u8], r: &mut Reader<'_>, batch: &mut Batch) -> Result<()> {
    let mut found = None;
    while let Some((k, id)) = r.field()? {
        match (id, k) {
            (1..=8, STRUCT) if found.is_none() => found = Some(typed(all, r, id as u8, batch)?),
            _ => r.skip(k, 4)?,
        }
    }
    let (view, n) = found.ok_or(Error::Protocol("a column with no values"))?;
    if batch.cols.is_empty() {
        batch.rows = n;
    } else if batch.rows != n {
        return Err(Error::Protocol("columns of different lengths"));
    }
    batch.cols.push(view);
    Ok(())
}

/// A typed column {1: list of values, 2: nulls}: where its values lie,
/// and how many there are.
fn typed(all: &[u8], r: &mut Reader<'_>, kind: u8, batch: &mut Batch) -> Result<(ColView, usize)> {
    let want = match kind {
        K_BOOL => BOOL,
        K_BYTE => BYTE,
        K_I16 => I16,
        K_I32 => I32,
        K_I64 => I64,
        K_DOUBLE => DOUBLE,
        K_STRING | K_BINARY => STRING,
        _ => return Err(Error::Protocol("an unknown column kind")),
    };
    let mut v = ColView { kind, at: 0, offs: batch.offs.len() as u32, nulls: (0, 0) };
    let mut n = None;
    while let Some((k, id)) = r.field()? {
        match (id, k) {
            (1, LIST) if n.is_none() => {
                let (e, count) = r.list()?;
                if count > 0 && e != want {
                    return Err(Error::Protocol("a column whose values are not of its kind"));
                }
                v.at = at(all, r);
                match fixed_size(want) {
                    // The count was checked against the bytes there are.
                    Some(size) => {
                        r.take(count * size)?;
                    }
                    None => {
                        batch.offs.reserve(count);
                        for _ in 0..count {
                            batch.offs.push(at(all, r));
                            r.bytes()?;
                        }
                    }
                }
                n = Some(count);
            }
            (2, STRING) => {
                let s = at(all, r) + 4;
                let b = r.bytes()?;
                v.nulls = (s, s + b.len() as u32);
            }
            _ => r.skip(k, 5)?,
        }
    }
    Ok((v, n.unwrap_or(0)))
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
    Err(Error::Config("TLS needs this crate's tls feature"))
}
