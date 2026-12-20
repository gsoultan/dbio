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
        /// Connects with a URL (`sqlserver://user:pass@host:1433?database=db`)
        /// or an ADO.NET connection string (`Server=host,1433;User ID=...`).
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Opens another session on this connection, which must have been
        /// made with MARS on ([`Config::mars`], `MultipleActiveResultSets=true`):
        /// a connection of its own to the caller, to run statements on while
        /// this one is in the middle of reading rows, sharing its socket and
        /// login. Each session reads its own replies; their packets are
        /// interleaved on the wire.
        pub $($kw)? fn mars_session(&mut self) -> Result<Conn> {
            Ok(Conn { core: $aw!(self.core.mars_session())? })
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

        /// Lets go of every cached statement; their handles are released on
        /// the server with the next statement that has parameters.
        pub fn clear_statement_cache(&mut self) {
            self.core.clear_statement_cache();
        }

        /// The rows the last statement affected.
        pub fn affected_rows(&self) -> u64 {
            self.core.affected_rows()
        }

        /// The current database, as the server last said.
        pub fn database(&self) -> &str {
            self.core.database()
        }

        /// The server's version: major, minor and build, such as
        /// `(16, 0, 4135)` for SQL Server 2022.
        pub fn server_version(&self) -> (u8, u8, u16) {
            self.core.server_version()
        }

        /// Whether the session is encrypted, not only its login.
        pub fn is_encrypted(&self) -> bool {
            self.core.is_encrypted()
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

        /// Resets the session as a fresh login would leave it: rolls back
        /// any transaction, drops temporary tables and prepared statements,
        /// and sets the options back. One round trip.
        pub $($kw)? fn reset(&mut self) -> Result<()> {
            $aw!(self.core.reset())
        }

        /// Ends the session.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close())
        }

        /// Turns the connection into a change data capture stream over the
        /// database's capture instances. CDC must be on for the database and
        /// its tables, with SQL Server Agent running the capture job.
        pub $($kw)? fn cdc_stream(mut self, opts: &CdcOptions) -> Result<CdcStream> {
            let state = $aw!(CdcState::start(&mut self.core, opts))?;
            Ok(CdcStream { conn: self, state })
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

        /// Starts a bulk load (`INSERT BULK`) into `table` of the columns
        /// named: add rows with [`BulkInsert::send`], end with
        /// [`BulkInsert::finish`]. `table` goes into the SQL as it is, so
        /// quote it as SQL needs. Dropped unfinished, the load is abandoned
        /// and no row of it kept.
        pub $($kw)? fn bulk_insert(&mut self, table: &str, columns: &[&str]) -> Result<BulkInsert<'_>> {
            $aw!(self.core.bulk_begin(table, columns, BulkOptions::default()))?;
            Ok(BulkInsert { conn: self })
        }

        /// [`bulk_insert`](Self::bulk_insert) with options: a table lock,
        /// constraints checked, triggers fired, NULLs kept.
        pub $($kw)? fn bulk_insert_with(&mut self, table: &str, columns: &[&str], opts: BulkOptions) -> Result<BulkInsert<'_>> {
            $aw!(self.core.bulk_begin(table, columns, opts))?;
            Ok(BulkInsert { conn: self })
        }

        /// Starts a batch: statements sent together in one request, each of
        /// which runs on its own.
        pub fn batch(&mut self) -> Batch<'_> {
            self.core.batch_start();
            Batch { conn: Some(self), err: None }
        }

        /// The same as [`batch`](Self::batch), named as PostgreSQL's
        /// driver names a batch whose statements run on their own.
        pub fn pipeline(&mut self) -> Batch<'_> {
            self.batch()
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

        /// Moves to the next result of a statement that returns several,
        /// skipping the rest of this one; `false` when there are no more.
        pub $($kw)? fn next_result(&mut self) -> Result<bool> {
            $aw!(self.raw.next_result())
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

macro_rules! batch_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Queues a statement. An error is kept and returned by `send`.
        pub $($kw)? fn add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> &mut Self {
            if self.err.is_none() {
                if let Some(conn) = self.conn.as_deref_mut() {
                    if let Err(e) = $aw!(conn.core.batch_add(sql, params)) {
                        self.err = Some(e);
                    }
                }
            }
            self
        }

        /// The number of statements queued.
        pub fn len(&self) -> usize {
            self.conn.as_ref().map_or(0, |c| c.core.batch.calls.len())
        }

        /// Whether nothing is queued.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Sends the batch. Read each statement's result from what this
        /// returns, in order.
        pub $($kw)? fn send(mut self) -> Result<BatchResults<'c>> {
            let Some(conn) = self.conn.take() else { return Err(Error::Closed) };
            if let Some(e) = self.err.take() {
                conn.core.batch_cancel();
                return Err(e);
            }
            Ok(BatchResults { raw: $aw!(conn.core.batch_send())? })
        }
    };
}

macro_rules! batch_results_api {
    ($($kw:ident)?; $aw:ident) => {
        /// How many results are left to read.
        pub fn remaining(&self) -> usize {
            self.raw.remaining()
        }

        /// Reads the next result, calling `f` on each row, and returns the
        /// number of rows, or the rows affected for a statement without any.
        pub $($kw)? fn for_each(&mut self, f: impl FnMut(&Row<'_>) -> Result<()>) -> Result<u64> {
            $aw!(self.raw.for_each(f))
        }

        /// Reads the next result and returns the rows it affected.
        pub $($kw)? fn execute(&mut self) -> Result<u64> {
            $aw!(self.raw.for_each(|_| Ok(())))
        }

        /// Reads the next result, which must be exactly one row.
        pub $($kw)? fn query_one<T: FromRow>(&mut self) -> Result<T> {
            $aw!(self.raw.query_one())
        }

        /// Reads the next result, which must be one row of one column.
        pub $($kw)? fn query_scalar<T: for<'a> FromSql<'a>>(&mut self) -> Result<T> {
            $aw!(self.raw.query_scalar())
        }

        /// Reads every result left, returning the first error.
        pub $($kw)? fn finish(mut self) -> Result<()> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! bulk_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Adds a row: its values in the order the columns were named. Rows
        /// go out in whole packets as they fill.
        #[inline]
        pub $($kw)? fn send<P: Params + ?Sized>(&mut self, row: &P) -> Result<()> {
            $aw!(self.conn.core.bulk_row(row))
        }

        /// Sends the rest and ends the load, returning the rows copied.
        pub $($kw)? fn finish(self) -> Result<u64> {
            $aw!(self.conn.core.bulk_finish())
        }
    };
}

macro_rules! cdc_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Waits for the next event, polling the change tables and waiting
        /// on the server between polls that find nothing. The event's rows
        /// are read from the stream's buffers: it borrows the stream until
        /// the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Event<'_>> {
            match $aw!(self.state.next(&mut self.conn.core, None))? {
                Some(ev) => Ok(ev),
                None => Err(Error::Protocol("a CDC wait ended without an event")),
            }
        }

        /// Waits up to `timeout` for the next event; `None` if none came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Event<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(self.state.next(&mut self.conn.core, Some(deadline)))
        }

        /// The lowest LSN the next poll reads from.
        pub fn next_lsn(&self) -> Lsn {
            self.state.from()
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// Ends the stream and the session.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.conn.core.close())
        }
    };
}
