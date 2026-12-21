//! The public API, written once for both front ends.
//!
//! Each macro takes the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. The types the methods name (`Conn`, `Rows`,
//! `Transaction`, ...) are the ones of the module the macro is expanded in.

/// Runs a core future over a blocking socket.
macro_rules! blocking {
    ($e:expr) => {
        dbio_core::transport::block_on($e)
    };
}

/// A public call of the blocking API: already done.
macro_rules! now {
    ($e:expr) => {
        $e
    };
}

/// Awaits a core future.
#[cfg(feature = "kinetio")]
macro_rules! awaiting {
    ($e:expr) => {
        $e.await
    };
}

macro_rules! conn_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects with a URL
        /// (`oracle://user:pass@host:1521/service`).
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement and returns the rows it affected. Rows it
        /// returns are read and discarded.
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
            $aw!(self.core.execute(sql, params))
        }

        /// Runs a query for a LOB, to read or write it in pieces rather than
        /// whole: the `CLOB`, `NCLOB` or `BLOB` in the first column of its
        /// first row. `None` when there is no row or the LOB is NULL. To
        /// write, select the row `FOR UPDATE` in a transaction.
        pub $($kw)? fn lob<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Option<Lob<'_>>> {
            if $aw!(self.core.lob_open(sql, params))? {
                Ok(Some(Lob { core: &mut self.core }))
            } else {
                Ok(None)
            }
        }

        /// Runs a DML statement or PL/SQL block once for each row of
        /// `rows` (array DML): in one round trip when the rows' bind types
        /// match, as they do for tuples of the same types. Returns the rows
        /// affected. The first row that fails ends the call with its error.
        /// Outside a transaction the call is all or nothing: it commits once
        /// every row ran, and rolls back on a failure. Inside one, the rows
        /// before the failure stay applied, as Oracle leaves them.
        pub $($kw)? fn execute_many<P: Params>(&mut self, sql: &str, rows: &[P]) -> Result<u64> {
            $aw!(self.core.execute_many(sql, rows, false))
        }

        /// Like [`execute_many`](Self::execute_many), but every row runs:
        /// returns the rows affected and the rows that failed, in order,
        /// each with its place in `rows` and its error. Outside a
        /// transaction the rows that succeeded are committed. A PL/SQL
        /// block stops at its first failure as with `execute_many`.
        pub $($kw)? fn execute_many_with_errors<P: Params>(&mut self, sql: &str, rows: &[P]) -> Result<(u64, &[BatchError])> {
            let n = $aw!(self.core.execute_many(sql, rows, true))?;
            Ok((n, self.core.batch_errors()))
        }

        /// Runs a PL/SQL block and returns the values of its OUT binds
        /// ([`Out`](crate::Out)) and IN OUT binds, in the order of the binds.
        /// The row stays valid until the connection is next used.
        #[inline]
        pub $($kw)? fn call<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Row<'_>> {
            $aw!(self.core.call(sql, params))
        }

        /// The implicit results (`DBMS_SQL.RETURN_RESULT`) of the last
        /// statement, in the order it returned them; read each with
        /// [`cursor_rows`](Self::cursor_rows).
        pub fn implicit_results(&self) -> impl ExactSizeIterator<Item = RefCursor> + use<> {
            self.core.implicit_results()
        }

        /// Reads the rows of a cursor the last statement opened: a REF
        /// CURSOR OUT bind or an implicit result. The cursor is closed once
        /// its rows are read or dropped.
        pub $($kw)? fn cursor_rows(&mut self, cursor: RefCursor) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.cursor_rows(cursor))? })
        }

        /// Runs a query and returns its first result's rows, read from the
        /// socket as they are asked for.
        #[inline]
        pub $($kw)? fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.query(sql, params))? })
        }

        /// Runs a query that must return exactly one row.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<R> {
            $aw!(self.core.query_opt(sql, params))?.ok_or_else(|| Error::NoRows)
        }

        /// Runs a query that returns at most one row.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Option<R>> {
            $aw!(self.core.query_opt(sql, params))
        }

        /// Runs a query that returns exactly one row of one column.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromSql<'a>, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), P>(sql, params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each row of the first result, returning how many it
        /// took; the first error `f` returns ends the calls and is returned
        /// once the reply has been read.
        pub $($kw)? fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(sql, params, f))
        }

        /// The object or collection type `name` (`SCHEMA.NAME`, or `NAME`
        /// in the current schema; quote a part to keep its case), described
        /// from the data dictionary once per connection. Build values of
        /// it with [`Object::new`](crate::object::Object::new) and its
        /// kin, and bind them as parameters.
        pub $($kw)? fn object_type(&mut self, name: &str) -> Result<std::sync::Arc<crate::object::ObjectType>> {
            $aw!(self.core.object_type(name))
        }

        /// Collects every row of the first result.
        pub $($kw)? fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<R>> {
            $aw!(self.core.query_all(sql, params))
        }

        /// Lets go of every cached statement; their cursors are closed on
        /// the server with the next request.
        pub fn clear_statement_cache(&mut self) {
            self.core.clear_statement_cache();
        }

        /// The rows the last statement affected.
        pub fn affected_rows(&self) -> u64 {
            self.core.affected_rows()
        }

        /// The server's version, such as `(23, 0, 0, 0, 0)` for Oracle
        /// Database 23ai.
        pub fn server_version(&self) -> (u8, u8, u8, u8, u8) {
            self.core.server_version()
        }

        /// Whether the connection is in a transaction.
        pub fn in_transaction(&self) -> bool {
            self.core.in_transaction()
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Checks, without a round trip and without waiting, that the server
        /// has not closed the connection.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Makes a round trip.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Hands the session of a DRCP connection ([`Config::drcp`]) back to
        /// the server's pool while the connection stays open, so that the
        /// pooled server can serve others; the next statement is given a
        /// session again, of the same connection class. Its cursors are
        /// closed first, and a transaction may not be open.
        ///
        /// [`Config::drcp`]: crate::Config::drcp
        pub $($kw)? fn release_session(&mut self) -> Result<()> {
            $aw!(self.core.drcp_release(0))
        }

        /// Ends the session.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close())
        }

        /// Starts a transaction, or a savepoint if one is already open.
        pub $($kw)? fn transaction(&mut self) -> Result<Transaction<'_>> {
            let depth = $aw!(self.core.begin(TxOptions::default()))?;
            Ok(Transaction { conn: self, depth, done: false })
        }

        /// Starts a transaction with the given characteristics. Inside a
        /// transaction this starts a savepoint, and the options are ignored.
        pub $($kw)? fn transaction_with(&mut self, opts: TxOptions) -> Result<Transaction<'_>> {
            let depth = $aw!(self.core.begin(opts))?;
            Ok(Transaction { conn: self, depth, done: false })
        }

    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row of this result, or `None` after its last.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
        }

        /// Reads to the end and returns how many rows this result had.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! tx_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Commits. A savepoint's commit only ends it: its work commits
        /// with the transaction's.
        pub $($kw)? fn commit(mut self) -> Result<()> {
            self.done = true;
            $aw!(self.conn.core.commit(self.depth))
        }

        /// Rolls back.
        pub $($kw)? fn rollback(mut self) -> Result<()> {
            self.done = true;
            $aw!(self.conn.core.rollback(self.depth))
        }

        /// Starts a savepoint inside this transaction.
        pub $($kw)? fn savepoint(&mut self) -> Result<Transaction<'_>> {
            let depth = $aw!(self.conn.core.begin(TxOptions::default()))?;
            Ok(Transaction { conn: &mut *self.conn, depth, done: false })
        }
    };
}

/// The LogMiner stream's methods, for both front ends.
macro_rules! logminer_api {
    ($($kw:ident)?; $aw:ident) => {
        $($kw)? fn open(mut conn: Conn, opts: &LogMinerOptions) -> Result<Self> {
            let (cdb, con): (String, String) =
                $aw!(conn.query_one("SELECT CDB, SYS_CONTEXT('USERENV', 'CON_NAME') FROM V$DATABASE", &()))?;
            let pdb_mode = cdb == "YES" && con != "CDB$ROOT";
            for sql in SESSION_SQL {
                $aw!(conn.execute(sql, &()))?;
            }
            let filter = opts.filter()?;
            let flush = match opts.flush_sql()? {
                Some((setup, flush)) => {
                    $aw!(conn.execute(&setup, &()))?;
                    flush
                }
                None => String::new(),
            };
            let exclude: Vec<String> = if opts.tables.is_empty() {
                let rows: Vec<(String,)> =
                    $aw!(conn.query_all("SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'Y'", &()))?;
                rows.into_iter().map(|(u,)| u).collect()
            } else {
                Vec::new()
            };
            let cs = Charsets { charset: conn.core.caps.charset, ncharset: conn.core.caps.ncharset };
            let contents = contents_sql(&filter);
            let mut state = MineState::new(exclude, cs);
            match opts.start {
                Start::After(p) => {
                    state.scn = p.restart - 1;
                    state.last_commit = p.commit;
                }
                Start::Scn(n) => {
                    state.scn = n - 1;
                    state.last_commit = state.scn;
                }
                Start::Now => {
                    let now: u64 = $aw!(conn.query_scalar("SELECT CURRENT_SCN FROM V$DATABASE", &()))?;
                    state.scn = now;
                    state.last_commit = now;
                }
            }
            Ok(LogMinerStream {
                conn,
                state,
                opts: opts.clone(),
                contents,
                pdb_mode,
                logs: String::new(),
                log_ends: Vec::new(),
                flush,
            })
        }

        /// The next change, DDL or commit, mining the redo as it is written
        /// and waiting the poll interval, on the server, while there is
        /// nothing new. The event borrows the stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Event<'_>> {
            while !$aw!(self.fill(None))? {}
            self.state.pop().ok_or(Error::Protocol("a LogMiner event went missing"))
        }

        /// Waits up to about `timeout` for the next event; `None` if none
        /// came. A window being mined is read to its end first.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Event<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            if !$aw!(self.fill(Some(deadline)))? {
                return Ok(None);
            }
            Ok(self.state.pop())
        }

        $($kw)? fn fill(&mut self, deadline: Option<std::time::Instant>) -> Result<bool> {
            loop {
                if let Some((owner, table)) = self.state.missing_meta() {
                    let cols: Vec<(String, String, u32, Option<String>)> =
                        $aw!(self.conn.query_all(COLS_SQL, &(owner.as_str(), table.as_str())))?;
                    let key: Vec<(String,)> = $aw!(self.conn.query_all(KEY_SQL, &(owner.as_str(), table.as_str())))?;
                    let mut m = TableMeta::new(&owner, &table);
                    m.columns = cols
                        .into_iter()
                        .map(|(name, data_type, segment_id, cs)| ColumnMeta {
                            name,
                            data_type,
                            segment_id,
                            national: cs.as_deref() == Some("NCHAR_CS"),
                        })
                        .collect();
                    m.key = key.into_iter().map(|(k,)| k).collect();
                    self.state.metas.push(m);
                    continue;
                }
                if self.state.has_ready() {
                    return Ok(true);
                }
                let now = std::time::Instant::now();
                if deadline.is_some_and(|d| now >= d) {
                    return Ok(false);
                }
                if $aw!(self.mine())? || self.state.has_ready() {
                    continue;
                }
                let mut wait = self.opts.poll_interval;
                if let Some(d) = deadline {
                    wait = wait.min(d.saturating_duration_since(std::time::Instant::now()));
                }
                if !wait.is_zero() {
                    $aw!(self.wait(wait))?;
                }
            }
        }

        /// Waits on the server, the socket's timeout stretched to cover it.
        $($kw)? fn wait(&mut self, d: std::time::Duration) -> Result<()> {
            use dbio_core::connect::Connect as _;
            let io = self.conn.core.io_timeout;
            self.conn.core.io.stream.set_timeout(io.map(|t| t + d))?;
            let r = $aw!(self.conn.execute("BEGIN DBMS_SESSION.SLEEP(:1); END;", &(d.as_secs_f64(),)));
            self.conn.core.io.stream.set_timeout(io)?;
            r.map(drop)
        }

        /// Mines the next window of redo; whether it moved.
        $($kw)? fn mine(&mut self) -> Result<bool> {
            let current: u64 = $aw!(self.conn.query_scalar("SELECT CURRENT_SCN FROM V$DATABASE", &()))?;
            if current <= self.state.scn + 1 {
                return Ok(false);
            }
            // Redo up to `current` may still be in the log buffer, unread
            // by LogMiner: a commit writes it out.
            if !self.flush.is_empty() {
                $aw!(self.conn.execute(&self.flush, &()))?;
            }
            let start = self.state.scn + 1;
            let end = current.min(self.state.scn.saturating_add(self.opts.window));
            // A log switch between listing the logs and starting can leave
            // the range without its file (ORA-01291), and so can a log
            // still being archived, which a PDB's own LogMiner looks for:
            // wait a little and try again, listing the logs anew. A PDB's
            // LogMiner also cannot read an online log that is no longer
            // current but still ACTIVE, as one stays, without archiving,
            // until a checkpoint: so it asks for one (needing ALTER
            // SYSTEM; without it, the retries wait for the server's own).
            let mut tries = 0u32;
            loop {
                if !self.pdb_mode {
                    $aw!(self.add_logs(start))?;
                }
                match $aw!(self.conn.execute(START_SQL, &(start, end))) {
                    Ok(_) => break,
                    Err(Error::Db(e)) if e.code == 1291 && tries < 6 => {
                        tries += 1;
                        if self.pdb_mode && tries == 1 {
                            let _ = $aw!(self.conn.execute("ALTER SYSTEM CHECKPOINT", &()));
                        }
                        $aw!(self.wait(std::time::Duration::from_millis(100 * u64::from(tries))))?;
                    }
                    Err(e) => return Err(e),
                }
            }
            let state = &mut self.state;
            let r = $aw!(self.conn.for_each(&self.contents, &(start, end), |row| {
                let csf: i32 = row.get(6)?;
                let rollback: i32 = row.get(7)?;
                state.take(&MinedRow {
                    scn: row.get(0)?,
                    op: row.get(1)?,
                    xid: row.get::<Option<&str>, _>(2)?.unwrap_or(""),
                    owner: row.get(3)?,
                    table: row.get(4)?,
                    redo: row.get(5)?,
                    csf: csf == 1,
                    rollback: rollback == 1,
                    row_id: row.get(8)?,
                    time: row.get(9)?,
                    con: row.get(10)?,
                })
            }));
            let e = $aw!(self.conn.execute(END_SQL, &()));
            r?;
            e?;
            self.state.scn = end;
            Ok(true)
        }

        /// Adds the online and archived logs that hold redo from `start` on.
        $($kw)? fn add_logs(&mut self, start: u64) -> Result<()> {
            self.logs.clear();
            self.log_ends.clear();
            let mut first = None;
            let (logs, ends) = (&mut self.logs, &mut self.log_ends);
            $aw!(self.conn.for_each(LOGS_SQL, &(start,), |row| {
                let name: &str = row.get(0)?;
                let f: u64 = row.get(1)?;
                first.get_or_insert(f);
                logs.push_str(name);
                ends.push(logs.len());
                Ok(())
            }))?;
            if first.is_none_or(|f| f > start) {
                return Err(Error::Config("the redo from the start SCN is no longer in the online or archived logs"));
            }
            let mut from = 0;
            for i in 0..self.log_ends.len() {
                let to = self.log_ends.get(i).copied().unwrap_or(from);
                let sql = if i == 0 { ADD_FIRST_SQL } else { ADD_MORE_SQL };
                let name = self.logs.get(from..to).unwrap_or("");
                $aw!(self.conn.execute(sql, &(name,)))?;
                from = to;
            }
            Ok(())
        }

        /// The SCN mined up to.
        pub fn scn(&self) -> u64 {
            self.state.scn
        }

        /// The tables' descriptions read so far.
        pub fn tables(&self) -> &[TableMeta] {
            &self.state.metas
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// Gives the connection back.
        pub fn into_conn(self) -> Conn {
            self.conn
        }
    };
}

macro_rules! lob_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The length: bytes of a BLOB, characters of a CLOB.
        pub $($kw)? fn len(&mut self) -> Result<u64> {
            $aw!(self.core.lob_len())
        }

        /// Whether the LOB holds nothing.
        pub $($kw)? fn is_empty(&mut self) -> Result<bool> {
            Ok($aw!(self.core.lob_len())? == 0)
        }

        /// The LOB's chunk size: reads and writes are fastest in multiples
        /// of it.
        pub $($kw)? fn chunk_size(&mut self) -> Result<u32> {
            $aw!(self.core.lob_chunk_size())
        }

        /// Reads up to `amount` bytes of a BLOB, or characters of a CLOB
        /// (as UTF-8), from `offset` (counted from 0), appending them to
        /// `out`. Returns how many were read; 0 past the end.
        pub $($kw)? fn read(&mut self, offset: u64, amount: u64, out: &mut Vec<u8>) -> Result<u64> {
            $aw!(self.core.lob_read(offset, amount, out))
        }

        /// Writes bytes to a BLOB at `offset` (from 0), growing it as needed.
        pub $($kw)? fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
            $aw!(self.core.lob_write(offset, data))
        }

        /// Writes text to a CLOB at `offset` (characters from 0).
        pub $($kw)? fn write_str(&mut self, offset: u64, text: &str) -> Result<()> {
            $aw!(self.core.lob_write(offset, text.as_bytes()))
        }

        /// Cuts the LOB to `len` bytes or characters.
        pub $($kw)? fn trim(&mut self, len: u64) -> Result<()> {
            $aw!(self.core.lob_trim(len))
        }
    };
}
