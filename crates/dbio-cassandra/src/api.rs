//! The public API, written once for both front ends.
//!
//! Each macro takes the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. The types the methods name (`Conn`, `Rows`,
//! `Batch`) are the ones of the module the macro is expanded in.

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
        /// (`cassandra://user:pass@host:9042/keyspace?consistency=...`).
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement. A statement with parameters is prepared once,
        /// cached, and executed by its id; one without goes as a query.
        /// Returns whether it was applied: `false` only for a lightweight
        /// transaction (`IF ...`) whose condition did not hold.
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<bool> {
            $aw!(self.core.execute(cql, params))
        }

        /// Runs a query and returns its rows, page by page as they are
        /// asked for.
        #[inline]
        pub $($kw)? fn query<P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<Rows<'_>> {
            $aw!(self.core.query(cql, params))?;
            Ok(Rows { raw: RawRows { core: &mut self.core } })
        }

        /// Runs a query that must return exactly one row.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<R> {
            $aw!(self.core.query_opt(cql, params))?.ok_or(Error::NoRows)
        }

        /// Runs a query that returns at most one row.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<Option<R>> {
            $aw!(self.core.query_opt(cql, params))
        }

        /// Runs a query that returns exactly one row of one column.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromCql<'a>, P: Params + ?Sized>(
            &mut self,
            cql: &str,
            params: &P,
        ) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), P>(cql, params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each row, every page of them, returning how many
        /// there were; the first error `f` returns ends the calls and is
        /// returned.
        pub $($kw)? fn for_each<P: Params + ?Sized, F>(&mut self, cql: &str, params: &P, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(cql, params, f))
        }

        /// Collects every row.
        pub $($kw)? fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> Result<Vec<R>> {
            $aw!(self.core.query_all(cql, params))
        }

        /// Prepares a statement into the cache now, so its first run is
        /// one round trip; returns how many parameters it takes.
        pub $($kw)? fn prepare(&mut self, cql: &str) -> Result<usize> {
            $aw!(self.core.prepare(cql))
        }

        /// Forgets every cached statement. The node keeps its own, so this
        /// costs only the next statements a PREPARE each.
        pub fn clear_statement_cache(&mut self) {
            self.core.cache.clear();
        }

        /// Makes `keyspace` the connection's. A statement that changes the
        /// keyspace with `USE` does the same.
        pub $($kw)? fn use_keyspace(&mut self, keyspace: &str) -> Result<()> {
            $aw!(self.core.use_keyspace(keyspace))
        }

        /// The connection's keyspace, empty if none.
        pub fn keyspace(&self) -> &str {
            self.core.keyspace()
        }

        /// Starts a batch: statements sent as one BATCH, applied together.
        pub fn batch(&mut self, kind: BatchKind) -> Batch<'_> {
            self.core.batch_start(kind);
            Batch { conn: self, err: None }
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Checks, without a round trip and without waiting, that the
        /// server has not closed the connection.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Makes a round trip: OPTIONS.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Ends the connection. The protocol has no goodbye: this closes
        /// the socket.
        pub fn close(mut self) -> Result<()> {
            self.core.close_now();
            Ok(())
        }
    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row, or `None` after the last; the next page is
        /// fetched when one ends.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> Columns<'_> {
            self.raw.columns()
        }

        /// Reads to the end and returns how many rows there were.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }

        /// The state that resumes the result after the current page, to
        /// page through it later on another call; `None` on the last page.
        pub fn paging_state(&self) -> Option<&[u8]> {
            self.raw.paging_state()
        }
    };
}

macro_rules! batch_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Adds a statement. One with parameters not yet cached is
        /// prepared now, in a round trip of its own. An error is kept and
        /// returned by `send`.
        pub $($kw)? fn add<P: Params + ?Sized>(&mut self, cql: &str, params: &P) -> &mut Self {
            if self.err.is_none() {
                if let Err(e) = $aw!(self.conn.core.batch_add(cql, params)) {
                    self.err = Some(e);
                }
            }
            self
        }

        /// The number of statements added.
        pub fn len(&self) -> usize {
            self.conn.core.batch_len()
        }

        /// Whether none were added.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Sends the batch, in one write, and returns whether it was
        /// applied: `false` only for a batch of lightweight transactions
        /// whose conditions did not hold.
        pub $($kw)? fn send(mut self) -> Result<bool> {
            if let Some(e) = self.err.take() {
                return Err(e);
            }
            $aw!(self.conn.core.batch_send())
        }
    };
}
