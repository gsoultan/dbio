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
        /// Connects with a URL (`mysql://user:pass@host:3306/db?ssl-mode=...`)
        /// or a Go DSN (`user:pass@tcp(host:3306)/db?...`).
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement and returns the rows it affected. A statement
        /// that returns rows has them read and discarded.
        #[inline]
        pub $($kw)? fn execute<T: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &T, params: &P) -> Result<u64> {
            $aw!(self.core.execute(stmt.statement(), params))
        }

        /// Runs a `LOAD DATA LOCAL INFILE ...` and sends what `data` reads as
        /// the file, whichever file the statement names, so that the server
        /// gets nothing but what is handed over. Returns the rows loaded.
        /// The server must allow it (`local_infile`, off by default on MySQL
        /// 8). A server that asks for a file during any other statement
        /// gets nothing and the connection is closed.
        pub $($kw)? fn load_data_local(&mut self, sql: &str, data: &mut impl std::io::Read) -> Result<u64> {
            $aw!(self.core.load_local(sql, data))
        }

        /// Runs a query and returns its rows, read from the socket as they
        /// are asked for.
        #[inline]
        pub $($kw)? fn query<T: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &T, params: &P) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.query(stmt.statement(), params))? })
        }

        /// Runs a query that must return exactly one row.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, T: ToStatement + ?Sized, P: Params + ?Sized>(
            &mut self,
            stmt: &T,
            params: &P,
        ) -> Result<R> {
            $aw!(self.core.query_opt(stmt.statement(), params))?.ok_or_else(|| Error::NoRows)
        }

        /// Runs a query that returns at most one row.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, T: ToStatement + ?Sized, P: Params + ?Sized>(
            &mut self,
            stmt: &T,
            params: &P,
        ) -> Result<Option<R>> {
            $aw!(self.core.query_opt(stmt.statement(), params))
        }

        /// Runs a query that returns exactly one row of one column.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromSql<'a>, T: ToStatement + ?Sized, P: Params + ?Sized>(
            &mut self,
            stmt: &T,
            params: &P,
        ) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), P>(stmt.statement(), params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each row, returning how many it took; the first
        /// error `f` returns ends the calls and is returned once the result
        /// has been read.
        pub $($kw)? fn for_each<T: ToStatement + ?Sized, P: Params + ?Sized, F>(
            &mut self,
            stmt: &T,
            params: &P,
            f: F,
        ) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(stmt.statement(), params, f))
        }

        /// Collects every row.
        pub $($kw)? fn query_all<R: FromRow, T: ToStatement + ?Sized, P: Params + ?Sized>(
            &mut self,
            stmt: &T,
            params: &P,
        ) -> Result<Vec<R>> {
            $aw!(self.core.query_all(stmt.statement(), params))
        }

        /// Prepares a statement and keeps it until `close_statement`,
        /// outside the cache's LRU.
        pub $($kw)? fn prepare(&mut self, sql: &str) -> Result<Statement> {
            $aw!(self.core.prepare(sql))
        }

        /// Streams a large value of parameter `param` (from 0) of a statement
        /// from `prepare`, in as many calls as it takes, without holding it
        /// whole: run the statement next with [`LongData`](crate::LongData)
        /// in that place. Each call appends; the execute ends the value.
        pub $($kw)? fn send_long_data(&mut self, stmt: Statement, param: usize, data: &[u8]) -> Result<()> {
            $aw!(self.core.send_long_data(stmt, param, data))
        }

        /// Runs a statement from `prepare` with a read-only cursor: the
        /// server holds the result and [`fetch`](Self::fetch) reads it a
        /// batch at a time, while the connection runs other statements in
        /// between. Executing the statement again, or closing it, closes
        /// the cursor.
        pub $($kw)? fn open_cursor<P: Params + ?Sized>(&mut self, stmt: Statement, params: &P) -> Result<()> {
            $aw!(self.core.open_cursor(stmt, params))
        }

        /// Up to `rows` more rows of `stmt`'s cursor (COM_STMT_FETCH); no
        /// rows once it has given them all.
        pub $($kw)? fn fetch(&mut self, stmt: Statement, rows: u32) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.fetch_cursor(stmt, rows))? })
        }

        /// The parameter count and the columns of a prepared statement.
        pub fn describe_statement(&self, stmt: Statement) -> Option<(usize, &[Column])> {
            self.core.describe_statement(stmt)
        }

        /// Closes a statement from `prepare` on the server. The close goes
        /// out with the next command, which it costs nothing.
        pub fn close_statement(&mut self, stmt: Statement) -> Result<()> {
            self.core.close_statement(stmt);
            Ok(())
        }

        /// Closes every cached statement on the server.
        pub fn clear_statement_cache(&mut self) -> Result<()> {
            self.core.clear_statement_cache();
            Ok(())
        }

        /// The rows the last statement affected.
        pub fn affected_rows(&self) -> u64 {
            self.core.affected_rows()
        }

        /// The AUTO_INCREMENT value the last INSERT generated.
        pub fn last_insert_id(&self) -> u64 {
            self.core.last_insert_id()
        }

        /// The warnings the last statement raised.
        pub fn warnings(&self) -> u16 {
            self.core.warnings()
        }

        /// The server's thread id for this connection.
        pub fn connection_id(&self) -> u32 {
            self.core.connection_id()
        }

        /// The server's version, without MariaDB's `5.5.5-` prefix.
        pub fn server_version(&self) -> &str {
            self.core.server_version()
        }

        /// Whether the server is MariaDB.
        pub fn is_mariadb(&self) -> bool {
            self.core.is_mariadb()
        }

        /// The server status flags of the last reply, such as
        /// [`STATUS_IN_TRANS`](crate::STATUS_IN_TRANS).
        pub fn status_flags(&self) -> u16 {
            self.core.status_flags()
        }

        /// Whether the connection is in a transaction.
        pub fn in_transaction(&self) -> bool {
            self.core.in_transaction()
        }

        /// A handle that cancels this connection's running statement.
        pub fn cancel_token(&self) -> CancelToken {
            self.core.cancel_token()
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
            $aw!(self.core.simple(crate::proto::COM_PING))
        }

        /// Resets the session: rolls back any transaction, drops temporary
        /// tables, user variables and prepared statements, as a fresh login
        /// would, without one.
        pub $($kw)? fn reset(&mut self) -> Result<()> {
            $aw!(self.core.reset())
        }

        /// Ends the session.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close())
        }

        /// Where the server is writing its binary log now (`SHOW BINARY LOG
        /// STATUS`, or `SHOW MASTER STATUS` on older servers), and its GTID
        /// set. Needs `REPLICATION CLIENT`.
        pub $($kw)? fn binlog_status(&mut self) -> Result<BinlogStatus> {
            $aw!(self.core.binlog_status())
        }

        /// Turns the connection into a binary log stream, as a replica: a
        /// change data capture source. Needs `REPLICATION SLAVE`, and the
        /// server `log_bin` with `binlog_format = ROW`.
        pub $($kw)? fn binlog_stream(mut self, opts: &BinlogOptions) -> Result<BinlogStream> {
            let state = $aw!(self.core.start_binlog(opts))?;
            Ok(BinlogStream { conn: self, state })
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

        /// Starts a batch: statements sent together, each of which runs on
        /// its own, so that a failure affects only that statement.
        pub fn batch(&mut self) -> Batch<'_> {
            self.core.batch_start();
            Batch { conn: Some(self), begins: 0, err: None }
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
        /// The next row, or `None` after the last.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
        }

        /// Reads to the end and returns how many rows there were.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! tx_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Commits.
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
        /// Queues a statement. A statement with parameters not yet cached is
        /// prepared now, in a round trip of its own. An error is kept and
        /// returned by `send`.
        pub $($kw)? fn add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> &mut Self {
            if self.err.is_none() {
                let conn = self.conn.as_deref_mut().expect("present until sent");
                match $aw!(conn.core.batch_add(sql, params)) {
                    Ok(b) => self.begins += b,
                    Err(e) => self.err = Some(e),
                }
            }
            self
        }

        /// The number of statements queued.
        pub fn len(&self) -> usize {
            self.conn.as_ref().map_or(0, |c| c.core.batch_slots.len())
        }

        /// Whether nothing is queued.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Sends the batch. Read each statement's result from what this
        /// returns, in order.
        pub $($kw)? fn send(mut self) -> Result<BatchResults<'c>> {
            let conn = self.conn.take().expect("present until sent");
            let begins = std::mem::take(&mut self.begins);
            if let Some(e) = self.err.take() {
                conn.core.batch_cancel(begins);
                return Err(e);
            }
            Ok(BatchResults { raw: $aw!(conn.core.batch_send(begins))? })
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

macro_rules! binlog_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Waits for the next event. An idle server sends heartbeats; one
        /// that sends nothing at all for the server timeout ends the stream
        /// with an error. Rows are read in place: the event borrows the
        /// stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Event<'_>> {
            match $aw!(self.state.next(&mut self.conn.core, None))? {
                Some(ev) => Ok(ev),
                None => Err(Error::Protocol("binlog wait ended without an event")),
            }
        }

        /// Waits up to `timeout` for the next event; `None` if none came.
        /// The stream stays usable.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Event<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(self.state.next(&mut self.conn.core, Some(deadline)))
        }

        /// Where the last transaction the stream delivered ends: a new
        /// stream started there resumes with the next one.
        pub fn position(&self) -> PositionRef<'_> {
            self.state.position()
        }

        /// Every transaction before the stream's next one, as a GTID set: a
        /// new stream started after it resumes there. It starts as the set
        /// the stream was started after, or the server's executed set for a
        /// stream that starts now, and grows with each transaction
        /// delivered. A stream started at a file position knows only what
        /// it delivered: save [`position`](Self::position) for it instead.
        pub fn gtid_set(&self) -> &GtidSet {
            self.state.gtid_set()
        }

        /// A table the stream has mapped, by id.
        pub fn table(&self, id: u64) -> Option<&TableMap> {
            self.state.table(id)
        }

        /// Whether the stream can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// Ends the stream and the session.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.conn.core.close())
        }
    };
}
