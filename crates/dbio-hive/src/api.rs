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
        /// Connects with a URL: `hive://user:pass@host:10000/db`, or
        /// `hives://` for TLS; see [`Config`]'s `from_str`.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement whose rows, if any, are not wanted, with
        /// parameters for its `?` placeholders (`&()` for none). It runs to
        /// its end before the server replies: one round trip, in the same
        /// write as the closing of the statement before.
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
            $aw!(self.core.execute(sql, params))
        }

        /// Runs a query and returns its rows, fetched in batches as they
        /// are read: two round trips for the first batch, the next asked
        /// for while one is read.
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

        /// Lists the databases whose names match a pattern, `%` and `_` as in
        /// `LIKE`; empty matches all. The columns are `TABLE_SCHEM` and
        /// `TABLE_CATALOG`.
        pub $($kw)? fn schemas(&mut self, schema_pattern: &str) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.schemas(schema_pattern))? })
        }

        /// Lists tables and views, as JDBC's `getTables` does: `TABLE_SCHEM`,
        /// `TABLE_NAME`, `TABLE_TYPE` and `REMARKS` among the columns.
        /// `types`, such as `TABLE` or `VIEW`, narrows the list if given.
        pub $($kw)? fn tables(&mut self, schema_pattern: &str, table_pattern: &str, types: &[&str]) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.tables(schema_pattern, table_pattern, types))? })
        }

        /// Lists columns, as JDBC's `getColumns` does: `TABLE_SCHEM`,
        /// `TABLE_NAME`, `COLUMN_NAME`, `TYPE_NAME`, `ORDINAL_POSITION` and
        /// more.
        pub $($kw)? fn table_columns(
            &mut self,
            schema_pattern: &str,
            table_pattern: &str,
            column_pattern: &str,
        ) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.table_columns(schema_pattern, table_pattern, column_pattern))? })
        }

        /// Starts a statement without waiting for it to run (`runAsync`):
        /// returns once the server has it. Then [`Conn::poll`] asks where
        /// it stands, [`Conn::wait`] waits with progress, [`Conn::logs`]
        /// reads what the server logs for it, [`Conn::cancel`] stops it, and
        /// [`Conn::results`] reads its rows. The next statement closes it.
        pub $($kw)? fn submit<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<()> {
            $aw!(self.core.submit(sql, params))
        }

        /// Where the submitted statement stands. The server holds the call
        /// up to its long-polling timeout (5 seconds by default) while the
        /// statement runs. A statement that failed returns its error.
        pub $($kw)? fn poll(&mut self) -> Result<OpStatus> {
            $aw!(self.core.poll())
        }

        /// Waits for the submitted statement to finish, calling `progress`
        /// with each status. A statement cancelled or past its query
        /// timeout is an error.
        pub $($kw)? fn wait<F: FnMut(&OpStatus)>(&mut self, progress: F) -> Result<()> {
            $aw!(self.core.wait(progress))
        }

        /// Cancels the submitted statement.
        pub $($kw)? fn cancel(&mut self) -> Result<()> {
            $aw!(self.core.cancel())
        }

        /// The rows of the submitted statement, waiting for it to finish
        /// first.
        pub $($kw)? fn results(&mut self) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.results())? })
        }

        /// Calls `f` with each line of the server's log for the submitted
        /// (or last) statement written since the last call, and returns how
        /// many there were. Read the log before the rows.
        pub $($kw)? fn logs<F: FnMut(&str)>(&mut self, f: F) -> Result<u64> {
            $aw!(self.core.logs(f))
        }

        /// Follows a table's rows by polling; see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// Checks that the session is open, with a call that touches no
        /// data.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// The server's name and version, such as `Apache Hive 4.0.1`.
        pub $($kw)? fn server_version(&mut self) -> Result<String> {
            $aw!(self.core.server_version())
        }

        /// The HiveServer2 protocol version the session speaks, 6 to 8.
        pub fn protocol_version(&self) -> i32 {
            self.core.protocol_version()
        }

        /// Whether the connection is closed: by [`Conn::close`] or a failed
        /// socket. A closed connection only returns [`Error::Closed`].
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a server that hung
        /// up; closes the connection if it did. Returns whether it is open.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Closes the session, waiting five seconds at most for the server,
        /// and the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close());
            Ok(())
        }
    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row, or `None` after the last. It borrows the batch it
        /// came in, and lives until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            // A row of the batch in hand needs no future.
            if self.raw.ready() {
                return Ok(Some(self.raw.take()));
            }
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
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
