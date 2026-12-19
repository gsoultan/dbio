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
