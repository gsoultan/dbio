//! The public API, written once for both front ends.
//!
//! The macros take the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. `Conn` and `Rows` are the types of the module
//! the macros are expanded in.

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
        /// Connects with a URL, `druid://user:pass@host:8888?sqlTimeZone=UTC`
        /// (see [`Config`]'s `from_str`), and asks the server whether it is
        /// up.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement whose rows are not wanted, with parameters for
        /// its `?` placeholders (`&()` for none), reading its rows to their
        /// end; returns how many there were. For ingestion, an `INSERT` or
        /// `REPLACE`, use [`Conn::submit_sql_task`].
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
            $aw!(self.core.execute(sql, params))
        }

        /// Runs a query and returns its rows, read as they arrive. Dropping
        /// the rows before their end closes the connection and cancels the
        /// query on Druid, before the client's next request.
        #[inline]
        pub $($kw)? fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.query(sql, params))? })
        }

        /// Runs a query that must return exactly one row.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<R> {
            $aw!(self.core.query_opt(sql, params))?.ok_or(Error::NoRows)
        }

        /// Runs a query that returns at most one row.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Option<R>> {
            $aw!(self.core.query_opt(sql, params))
        }

        /// Runs a query that returns exactly one row of one value.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromValue<'a>, P: Params + ?Sized>(
            &mut self,
            sql: &str,
            params: &P,
        ) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), P>(sql, params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each row, returning how many there were; the first
        /// error `f` returns ends the calls and is returned.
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

        /// Runs a native JSON query, such as a `timeseries` or `topN`, and
        /// returns Druid's answer as it is, borrowed until the next request.
        pub $($kw)? fn native(&mut self, query: &str) -> Result<&str> {
            $aw!(self.core.native(query))
        }

        /// Cancels a running SQL query by its id.
        pub $($kw)? fn cancel(&mut self, query_id: &str) -> Result<()> {
            $aw!(self.core.cancel(query_id))
        }

        /// Submits SQL-based ingestion, an `INSERT` or `REPLACE` that the
        /// multi-stage query engine runs as a task, with parameters for its
        /// `?` placeholders; returns the task's id.
        pub $($kw)? fn submit_sql_task<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<String> {
            $aw!(self.core.submit_sql_task(sql, params))
        }

        /// An ingestion task's status.
        pub $($kw)? fn task_status(&mut self, task_id: &str) -> Result<Task> {
            $aw!(self.core.task_status(task_id))
        }

        /// Waits for a task to end, `timeout` at most; a task that failed
        /// is an error.
        pub $($kw)? fn wait_task(&mut self, task_id: &str, timeout: std::time::Duration) -> Result<Task> {
            $aw!(self.core.wait_task(task_id, timeout))
        }

        /// Submits a statement to the multi-stage engine to run on its own
        /// (`/druid/v2/sql/statements`, `executionMode` `ASYNC`), with
        /// parameters for its `?` placeholders, and returns at once with
        /// its id and state. A `SELECT` keeps its results for
        /// [`Conn::results`]; an `INSERT` or `REPLACE` ingests.
        pub $($kw)? fn submit<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<&Statement> {
            $aw!(self.core.submit(sql, params))
        }

        /// Where a submitted statement stands, and the size of its results
        /// once done.
        pub $($kw)? fn statement(&mut self, id: &str) -> Result<&Statement> {
            $aw!(self.core.statement(id))
        }

        /// Waits for a submitted statement to end, `timeout` at most,
        /// looking at it with growing pauses; one that failed or was
        /// cancelled is an error.
        pub $($kw)? fn wait_statement(&mut self, id: &str, timeout: std::time::Duration) -> Result<&Statement> {
            $aw!(self.core.wait_statement(id, timeout))
        }

        /// Cancels a submitted statement.
        pub $($kw)? fn cancel_statement(&mut self, id: &str) -> Result<()> {
            $aw!(self.core.cancel_statement(id))
        }

        /// A finished statement's results, all its pages, read as they
        /// arrive as a query's rows are.
        pub $($kw)? fn results(&mut self, id: &str) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.results(id, None))? })
        }

        /// One page of a finished statement's results, counted from 0.
        pub $($kw)? fn results_page(&mut self, id: &str, page: u32) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.results(id, Some(page)))? })
        }

        /// Sets a query context entry for the queries that follow, over
        /// the configuration's: `true`, `false` and integers are sent as
        /// such, any other value as a string.
        pub fn set_context(&mut self, name: &str, value: &str) -> Result<()> {
            self.core.set_context(name, value)
        }

        /// Sets a query context entry whose value is JSON as written, such
        /// as an object; JSON that does not parse is refused.
        pub fn set_context_json(&mut self, name: &str, json: &str) -> Result<()> {
            self.core.set_context_json(name, json)
        }

        /// Takes back a context entry set on this client.
        pub fn remove_context(&mut self, name: &str) {
            self.core.remove_context(name)
        }

        /// Takes back every context entry set on this client: the
        /// configuration's go on.
        pub fn clear_context(&mut self) {
            self.core.clear_context()
        }

        /// The datasources that have segments loaded.
        pub $($kw)? fn datasources(&mut self) -> Result<Vec<String>> {
            $aw!(self.core.datasources())
        }

        /// Marks a datasource's segments unused, which unloads them; a kill
        /// task deletes them for good.
        pub $($kw)? fn drop_datasource(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.drop_datasource(name))
        }

        /// Follows a datasource's rows by polling; see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// Asks the server whether it is up.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// The server's Druid version, such as `34.0.0`.
        pub $($kw)? fn server_version(&mut self) -> Result<String> {
            $aw!(self.core.server_version())
        }

        /// The id of the last query, which [`Conn::cancel`] takes.
        pub fn query_id(&self) -> &str {
            self.core.query_id()
        }

        /// Whether the client is closed, by [`Conn::close`].
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a server that hung
        /// up, and lets the connection go if it did: the next request opens
        /// another. Returns whether the client is open.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Cancels a query dropped unread, waiting five seconds at most, and
        /// closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close());
            Ok(())
        }
    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row, or `None` after the last. It borrows the line it
        /// came in, and lives until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
        }

        /// The query's id, which [`Conn::cancel`] takes.
        pub fn query_id(&self) -> &str {
            self.raw.query_id()
        }

        /// Reads to the end and returns how many rows the result had.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! poll_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next change, polling until one comes.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<crate::poll::Change<'_>> {
            // With no deadline, a poll comes back only with a change.
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, None))?.ok_or(Error::Closed)
        }

        /// Waits up to about `timeout` for the next change; `None` if none
        /// came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<crate::poll::Change<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, Some(deadline)))
        }

        /// The connection, to run statements between polls.
        pub fn conn(&mut self) -> &mut Conn {
            self.state.let_go();
            &mut self.conn
        }

        /// Gives the connection back.
        pub fn into_conn(self) -> Conn {
            self.conn
        }
    };
}
