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
        /// Connects with a URL, `trino://user@host:8443/catalog/schema`
        /// (see [`Config`]'s `from_str`), and asks the coordinator whether
        /// it is up.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement whose rows are not wanted, such as `INSERT`,
        /// `CREATE TABLE` or `SET SESSION`, with parameters for its `?`
        /// placeholders (`&()` for none), to its end. Returns the number of
        /// rows it changed, if the statement counts them.
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Option<u64>> {
            $aw!(self.core.execute(sql, params))
        }

        /// Runs a query and returns its rows, fetched a page at a time as
        /// they are read. Dropping the rows before their end cancels the
        /// query, before the client's next request.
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

        /// Runs a statement to its end, as [`Conn::execute`] does, calling
        /// `progress` with the query's stats as each page comes: its state,
        /// its progress, its splits, the rows it has read.
        pub $($kw)? fn execute_with<P: Params + ?Sized, F: FnMut(&QueryStats)>(
            &mut self,
            sql: &str,
            params: &P,
            progress: F,
        ) -> Result<Option<u64>> {
            $aw!(self.core.execute_with(sql, params, progress))
        }

        /// The stats of the last query's last page read.
        pub fn stats(&self) -> &QueryStats {
            self.core.stats()
        }

        /// Follows a table's rows by polling; see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// Asks the coordinator whether it is up and has finished starting.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// The coordinator's version, such as `476`.
        pub $($kw)? fn server_version(&mut self) -> Result<String> {
            $aw!(self.core.server_version())
        }

        /// Where unqualified names resolve now, after any `USE`.
        pub fn catalog(&self) -> &str {
            self.core.catalog()
        }

        /// The current schema.
        pub fn schema(&self) -> &str {
            self.core.schema()
        }

        /// A session property, as the configuration or `SET SESSION` set it.
        pub fn session_property(&self, name: &str) -> Option<&str> {
            self.core.session_property(name)
        }

        /// The coordinator's id for the last query.
        pub fn query_id(&self) -> &str {
            self.core.query_id()
        }

        /// The kind of the last statement, such as `INSERT` or
        /// `CREATE TABLE`, once the coordinator says.
        pub fn update_type(&self) -> &str {
            self.core.update_type()
        }

        /// Whether the client is closed, by [`Conn::close`].
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a coordinator that
        /// hung up, and lets the connection go if it did: the next request
        /// opens another. Returns whether the client is open.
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
        /// The next row, or `None` after the last. It borrows the page it
        /// came in, and lives until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            // A row of the page in hand needs no future.
            if self.raw.ready() {
                return self.raw.take().map(Some);
            }
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
        }

        /// The coordinator's id for the query.
        pub fn query_id(&self) -> &str {
            self.raw.query_id()
        }

        /// The query's stats, from the last page read.
        pub fn stats(&self) -> &QueryStats {
            self.raw.stats()
        }

        /// The number of rows the statement changed, once the rows are
        /// read, if it counts them.
        pub fn update_count(&self) -> Option<u64> {
            self.raw.update_count()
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
