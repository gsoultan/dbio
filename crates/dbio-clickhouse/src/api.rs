//! The public API, written once for both front ends.
//!
//! Each macro takes the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. The types the methods name (`Conn`, `Rows`,
//! `Insert`, ...) are the ones of the module the macro is expanded in.

/// Runs a core future over a blocking socket.
macro_rules! blocking {
    ($e:expr) => {
        dbio_core::transport::block_on($e)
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
        /// (`clickhouse://user:pass@host:9000/database`).
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement and returns the rows it wrote, as the server
        /// counts them. Rows it returns are read and discarded.
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
            $aw!(self.core.execute(sql, params))
        }

        /// Runs a query and returns its rows, read from the socket block by
        /// block as they are asked for.
        #[inline]
        pub $($kw)? fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.query(sql, params))? })
        }

        /// Runs a query that must return a row, and returns its first.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<R> {
            $aw!(self.core.query_opt(sql, params))?.ok_or_else(|| Error::NoRows)
        }

        /// Runs a query and returns its first row, if it has one.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Option<R>> {
            $aw!(self.core.query_opt(sql, params))
        }

        /// Runs a query and returns the first column of its first row.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromSql<'a>, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), P>(sql, params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each row, returning how many it took; the first
        /// error `f` returns ends the calls and is returned once the reply
        /// has been read.
        pub $($kw)? fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(sql, params, f))
        }

        /// Collects every row.
        pub $($kw)? fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<R>> {
            $aw!(self.core.query_all(sql, params))
        }

        /// Starts an insert of rows sent as blocks, the fastest way to load
        /// data: `sql` is `INSERT INTO table` or `INSERT INTO table (a, b)`,
        /// with neither `VALUES` nor `SELECT`.
        pub $($kw)? fn insert(&mut self, sql: &str) -> Result<Insert<'_>> {
            $aw!(self.core.insert_begin(sql))?;
            Ok(Insert { conn: self, done: false })
        }

        /// How far the last query got, as the server reported it: rows and
        /// bytes read and written, and the time it took.
        pub fn progress(&self) -> Progress {
            self.core.progress_now()
        }

        /// The server's log lines for the last query, sent when the
        /// `send_logs_level` setting asks for them; at most 10,000 are
        /// kept, and [`server_logs_dropped`](Self::server_logs_dropped)
        /// counts the rest.
        pub fn server_logs(&self) -> &[ServerLog] {
            self.core.server_logs().0
        }

        /// The log lines of the last query past the 10,000 kept.
        pub fn server_logs_dropped(&self) -> u64 {
            self.core.server_logs().1
        }

        /// Sends the next statement with this id rather than one the server
        /// makes, so that it can be found in `system.processes` and
        /// `system.query_log`, or stopped with
        /// [`kill_query`](Self::kill_query) from another connection.
        pub fn set_query_id(&mut self, id: &str) {
            self.core.set_query_id(id)
        }

        /// Sends `table` with the next statement, which reads it by its name
        /// as a temporary table. Several can be sent, under different names.
        pub fn external_table(&mut self, table: &ExternalTable) -> Result<()> {
            self.core.external_table(table)
        }

        /// Stops the query of id `id`, running on another connection
        /// (`KILL QUERY ... SYNC`): whether one was found.
        pub $($kw)? fn kill_query(&mut self, id: &str) -> Result<bool> {
            $aw!(self.core.kill_query(id))
        }

        /// The rows the last statement or insert wrote.
        pub fn affected_rows(&self) -> u64 {
            self.core.affected_rows()
        }

        /// The server's version: major, minor and patch.
        pub fn server_version(&self) -> (u64, u64, u64) {
            let s = &self.core.server;
            (s.major, s.minor, s.patch)
        }

        /// The server's time zone, in which it shows a `DateTime` with
        /// none of its own as text.
        pub fn server_timezone(&self) -> &str {
            &self.core.server.timezone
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

        /// Closes the connection. The protocol has no goodbye: the server
        /// ends the session when the socket closes.
        pub fn close(mut self) -> Result<()> {
            self.core.close_now();
            Ok(())
        }
    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row, or `None` after the last.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            // A row of the block in hand needs no future, nor the copy of
            // one that reads blocks.
            if self.raw.ready() {
                return Ok(Some(self.raw.take()));
            }
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
        }

        /// How far the query has got, as the server has reported it so far.
        pub fn progress(&self) -> Progress {
            self.raw.conn.progress_now()
        }

        /// Reads to the end and returns how many rows the result had.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! insert_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Appends a row: a tuple of one value per column, in the order of
        /// [`columns`](Self::columns). A row that does not fit its columns
        /// is refused whole, and the insert goes on.
        ///
        /// Rows are gathered into a block, sent once it holds
        /// [`Config::insert_block_rows`] of them.
        #[inline]
        pub $($kw)? fn append<R: InsertRow + ?Sized>(&mut self, row: &R) -> Result<()> {
            if self.conn.core.insert_row(row)? { $aw!(self.conn.core.flush_insert()) } else { Ok(()) }
        }

        /// The columns the server takes, in order.
        pub fn columns(&self) -> &[Column] {
            self.conn.core.insert_columns()
        }

        /// The rows appended and not yet sent.
        pub fn pending(&self) -> usize {
            self.conn.core.insert_pending()
        }

        /// Sends the rows left and ends the insert, returning how many rows
        /// it sent in all.
        pub $($kw)? fn end(mut self) -> Result<u64> {
            self.done = true;
            $aw!(self.conn.core.insert_end())
        }
    };
}

/// A call of the front end's own method: as it is on the blocking API.
macro_rules! now {
    ($e:expr) => {
        $e
    };
}

/// A poll stream's methods.
macro_rules! poll_api {
    ($($kw:ident)?; $aw:ident; $own:ident; $sleep:ident) => {
        pub(crate) $($kw)? fn open(mut conn: Conn, opts: &PollOptions) -> Result<Self> {
            let mut state = PollState::new(opts)?;
            let q = state.describe_sql();
            let mut rows = $aw!(conn.core.query(&q, &()))?;
            let r = state.describe(rows.columns(), opts);
            $aw!(rows.finish())?;
            r?;
            if opts.starts_now() {
                let q = state.last_sql();
                let mut rows = $aw!(conn.core.query(&q, &()))?;
                let r = match $aw!(rows.next())? {
                    Some(row) => state.start_after(&row),
                    None => Ok(()),
                };
                $aw!(rows.finish())?;
                r?;
            }
            Ok(PollStream { conn, state })
        }

        /// The next change, polling until one comes.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Change<'_>> {
            while !$own!(self.fill(None))? {}
            self.take()
        }

        /// Waits up to about `timeout` for the next change; `None` if none
        /// came. A poll under way when the time is up is read on.
        pub $($kw)? fn next_timeout(&mut self, timeout: Duration) -> Result<Option<Change<'_>>> {
            let deadline = Instant::now() + timeout;
            if !$own!(self.fill(Some(deadline)))? {
                return Ok(None);
            }
            self.take().map(Some)
        }

        fn take(&mut self) -> Result<Change<'_>> {
            let r = self.state.row;
            self.state.row += 1;
            self.state.got += 1;
            let row = self.conn.core.row(r);
            self.state.take(row)
        }

        /// Makes a row ready: true, or false once `deadline` passed.
        $($kw)? fn fill(&mut self, deadline: Option<Instant>) -> Result<bool> {
            loop {
                if self.conn.core.is_closed() {
                    self.state.open = false;
                    return Err(Error::Closed);
                }
                if self.state.open {
                    if self.state.row < self.conn.core.result.rows {
                        return Ok(true);
                    }
                    match $aw!(self.conn.core.next_block()) {
                        Ok(true) => {
                            self.state.row = 0;
                            self.state.blocks += 1;
                        }
                        Ok(false) => self.state.ended(),
                        Err(e) => {
                            self.state.open = false;
                            return Err(e);
                        }
                    }
                    continue;
                }
                let now = Instant::now();
                if let Some(t) = self.state.idle_until {
                    if t > now {
                        let until = deadline.map_or(t, |d| d.min(t));
                        if until > now {
                            $sleep!(until - now);
                        }
                        let now = Instant::now();
                        if deadline.is_some_and(|d| now >= d) && now < t {
                            return Ok(false);
                        }
                        continue;
                    }
                    self.state.idle_until = None;
                }
                if deadline.is_some_and(|d| now >= d) {
                    return Ok(false);
                }
                self.state.build();
                let rows = $aw!(self.conn.core.query(&self.state.sql, &()))?;
                let done = rows.done;
                self.state.started();
                if done {
                    self.state.ended();
                }
            }
        }

        /// Whether the connection is closed.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// The connection back, the poll under way read to its end.
        pub $($kw)? fn into_conn(mut self) -> Result<Conn> {
            if self.state.open {
                self.state.open = false;
                $aw!(self.conn.core.drain_result(self.state.blocks))?;
            }
            Ok(self.conn)
        }
    };
}
