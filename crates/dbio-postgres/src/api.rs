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
        /// Connects with a URL or key=value connection string.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`], trying its hosts in order. A refusal
        /// that another host would give too, a wrong password or a missing
        /// database, stops there.
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a statement and returns how many rows it affected. Rows it
        /// returns are read and discarded.
        #[inline]
        pub $($kw)? fn execute<T: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &T, params: &P) -> Result<u64> {
            $aw!(self.core.execute(stmt.statement(), params))
        }

        /// Runs a query and returns its rows, read from the socket one at a
        /// time as [`Rows::next`] asks for them.
        #[inline]
        pub $($kw)? fn query<T: ToStatement + ?Sized, P: Params + ?Sized>(&mut self, stmt: &T, params: &P) -> Result<Rows<'_>> {
            let slot = $aw!(self.core.run(stmt.statement(), params))?;
            Ok(Rows { raw: RawRows::new(&mut self.core, slot) })
        }

        /// Runs a query and hands the connection to the [`RowStream`] that
        /// reads its rows, for a result that is long or never ends, such as
        /// a CockroachDB changefeed's: the stream can wait for the next row
        /// with a bound, and closing it ends the query with the connection
        /// rather than reading it to the end.
        pub $($kw)? fn query_stream<T: ToStatement + ?Sized, P: Params + ?Sized>(
            mut self,
            stmt: &T,
            params: &P,
        ) -> Result<RowStream> {
            let slot = $aw!(self.core.run(stmt.statement(), params))?;
            Ok(RowStream { conn: self, state: StreamState::new(slot) })
        }

        /// Runs a query that returns exactly one row, and converts it.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, T: ToStatement + ?Sized, P: Params + ?Sized>(
            &mut self,
            stmt: &T,
            params: &P,
        ) -> Result<R> {
            $aw!(self.core.query_opt(stmt.statement(), params))?.ok_or_else(|| Error::NoRows)
        }

        /// Runs a query that returns at most one row, and converts it.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, T: ToStatement + ?Sized, P: Params + ?Sized>(
            &mut self,
            stmt: &T,
            params: &P,
        ) -> Result<Option<R>> {
            $aw!(self.core.query_opt(stmt.statement(), params))
        }

        /// Runs a query that returns one row of one column, and converts it.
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

        /// Runs a query and calls `f` with each row; the first error `f`
        /// returns ends the calls and is returned once the result has been
        /// read. Nothing is collected, so the rows cost no allocation.
        /// Returns how many rows `f` took.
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

        /// Runs a query and collects every row converted to `R`.
        pub $($kw)? fn query_all<R: FromRow, T: ToStatement + ?Sized, P: Params + ?Sized>(
            &mut self,
            stmt: &T,
            params: &P,
        ) -> Result<Vec<R>> {
            $aw!(self.core.query_all(stmt.statement(), params))
        }

        /// Runs one or more statements separated by semicolons with the
        /// simple protocol, with no parameters, discarding any rows: for DDL
        /// and scripts.
        pub $($kw)? fn batch_execute(&mut self, sql: &str) -> Result<()> {
            $aw!(self.core.batch_execute(sql))
        }

        /// Prepares a statement on the server and keeps it there until
        /// `deallocate`, apart from the cache, which never evicts it.
        pub $($kw)? fn prepare(&mut self, sql: &str) -> Result<Statement> {
            $aw!(self.core.prepare(sql))
        }

        /// The parameter types and result columns of a prepared statement.
        pub fn describe_statement(&self, stmt: Statement) -> Option<(&[u32], &[Column])> {
            self.core.describe_statement(stmt)
        }

        /// Removes a prepared statement from the server.
        pub $($kw)? fn deallocate(&mut self, stmt: Statement) -> Result<()> {
            $aw!(self.core.deallocate(stmt))
        }

        /// Closes every statement on the server and empties the cache.
        pub $($kw)? fn clear_statement_cache(&mut self) -> Result<()> {
            $aw!(self.core.clear_statement_cache())
        }

        /// Notifications received so far from `LISTEN`ed channels. They
        /// arrive with the replies to statements; `wait_for_notification`
        /// waits for one without running anything.
        pub fn notifications(&mut self) -> &mut std::collections::VecDeque<Notification> {
            self.core.notifications()
        }

        /// Waits up to `timeout` for a notification. A timeout returns
        /// `None` and leaves the connection usable.
        pub $($kw)? fn wait_for_notification(&mut self, timeout: std::time::Duration) -> Result<Option<Notification>> {
            $aw!(self.core.wait_for_notification(timeout))
        }

        /// Calls `f` with every notice the server sends, such as `RAISE NOTICE`.
        pub fn set_notice_handler(&mut self, f: impl FnMut(&DbError) + Send + 'static) {
            self.core.set_notice_handler(Box::new(f));
        }

        /// A server parameter as last reported, such as `server_version`.
        pub fn parameter(&self, name: &str) -> Option<&str> {
            self.core.parameter(name)
        }

        /// The protocol version in use, as (3, minor): (3, 0), or (3, 2)
        /// with PostgreSQL 18 when 3.2 was asked for.
        pub fn protocol_version(&self) -> (u16, u16) {
            (3, self.core.protocol)
        }

        /// The backend's process ID.
        pub fn process_id(&self) -> i32 {
            self.core.process_id()
        }

        /// A handle that cancels this connection's running statement.
        pub fn cancel_token(&self) -> CancelToken {
            self.core.cancel_token()
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// The transaction status: `b'I'` idle, `b'T'` in a transaction,
        /// `b'E'` in a failed one.
        pub fn transaction_status(&self) -> u8 {
            self.core.transaction_status()
        }

        /// Checks, without a round trip and without waiting, that the server
        /// has not closed the connection or ended the session.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Makes a round trip.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.batch_execute(""))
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

        /// Starts a batch: statements sent together and run as one
        /// implicit transaction, so that a failure stops the ones after it.
        pub fn batch(&mut self) -> Batch<'_> {
            self.core.batch_start(false);
            Batch { conn: Some(self), err: None }
        }

        /// Starts a pipeline: a batch whose statements each run on their
        /// own, so that a failure affects only that statement. Inside a
        /// transaction they all belong to it, as any statement does.
        pub fn pipeline(&mut self) -> Batch<'_> {
            self.core.batch_start(true);
            Batch { conn: Some(self), err: None }
        }

        /// Starts a `COPY ... FROM STDIN` in any format, whose data is then
        /// written with [`CopyIn::write_raw`], or with [`CopyIn::write_row`]
        /// for `FORMAT binary`. The COPY statement goes out with the first
        /// chunk of data, so a copy costs one round trip.
        pub fn copy_in(&mut self, copy_sql: &str) -> Result<CopyIn<'_>> {
            self.core.check()?;
            Ok(CopyIn { raw: self.core.copy_in(copy_sql)? })
        }

        /// Copies rows into `table`'s `columns` with binary COPY, and
        /// returns how many were copied. Each row is a tuple, or anything
        /// else that is [`Params`]; values are converted to the columns'
        /// types as parameters are, so an `i64` fills an `int4` column if it
        /// fits. The column types are learnt once, from the statement cache.
        pub $($kw)? fn copy_in_rows<I>(&mut self, table: &[&str], columns: &[&str], rows: I) -> Result<u64>
        where
            I: IntoIterator,
            I::Item: Params,
        {
            $aw!(self.core.copy_in_rows(table, columns, rows))
        }

        /// `IDENTIFY_SYSTEM` on a replication connection: the cluster's
        /// identifier, timeline and current WAL position.
        pub $($kw)? fn identify_system(&mut self) -> Result<SystemIdentity> {
            $aw!(self.core.identify_system())
        }

        /// Creates a logical replication slot with output plugin `plugin`
        /// (`pgoutput` for [`start_replication`](Self::start_replication)),
        /// on a replication connection. A temporary slot is dropped when the
        /// connection ends. Returns `None` if the slot exists and
        /// `if_missing` is set.
        pub $($kw)? fn create_replication_slot(
            &mut self,
            name: &str,
            plugin: &str,
            temporary: bool,
            if_missing: bool,
        ) -> Result<Option<SlotInfo>> {
            $aw!(self.core.create_replication_slot(name, plugin, temporary, if_missing))
        }

        /// Drops a replication slot; with `wait`, waits for a connection
        /// still using it to let go rather than failing.
        pub $($kw)? fn drop_replication_slot(&mut self, name: &str, wait: bool) -> Result<()> {
            $aw!(self.core.drop_replication_slot(name, wait))
        }

        /// Takes a base backup, as `pg_basebackup` does, on a connection
        /// opened with [`Config::physical_replication`]
        /// (`replication=true`). Read its archives and manifest with
        /// [`BaseBackup::next`] to the end; dropping it before then closes
        /// the connection.
        pub $($kw)? fn base_backup(&mut self, opts: &BaseBackupOptions) -> Result<BaseBackup<'_>> {
            let state = $aw!(self.core.base_backup(opts))?;
            Ok(BaseBackup { core: &mut self.core, state })
        }

        /// Starts streaming a logical replication slot through `pgoutput`,
        /// on a connection opened with [`Config::replication`]
        /// (`replication=database`). The connection becomes the stream.
        pub $($kw)? fn start_replication(mut self, opts: &ReplicationOptions) -> Result<ReplicationStream> {
            let state = $aw!(self.core.start_replication(opts))?;
            Ok(ReplicationStream { conn: self, state })
        }

        /// Runs a `COPY ... TO STDOUT` and writes the data, in whatever
        /// format the statement asks for, to `out`. Returns the rows copied.
        pub $($kw)? fn copy_out(&mut self, copy_sql: &str, out: &mut impl std::io::Write) -> Result<u64> {
            $aw!(self.core.copy_out(copy_sql, out))
        }
    };
}

macro_rules! row_stream_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row, or `None` after the last. Rows are read in place:
        /// one borrows the stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.state.next(&mut self.conn.core, None))
        }

        /// Waits up to `timeout` for the next row: `None` when none came in
        /// time or the result ended ([`is_done`](Self::is_done) tells
        /// which). A wait that ends leaves the stream usable.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Row<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(self.state.next(&mut self.conn.core, Some(deadline)))
        }

        /// Whether the result has been read to its end.
        pub fn is_done(&self) -> bool {
            self.state.done
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.state.columns(&self.conn.core)
        }

        /// The rows affected, known once the last row has been read.
        pub fn rows_affected(&self) -> u64 {
            self.state.rows_affected()
        }

        /// Whether the connection can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// Gives the connection back once the result has been read to its
        /// end; `None` (the connection closed) while it has not.
        pub fn into_conn(self) -> Option<Conn> {
            if self.state.done && !self.conn.is_closed() { Some(self.conn) } else { None }
        }

        /// Closes the connection, which ends the query on the server.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.conn.core.close())
        }
    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row, or `None` after the last. An error the server
        /// reports mid-result is returned once the result has been read
        /// through.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
        }

        /// Reads to the end and returns the rows affected, as the command
        /// tag counts them.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }

        /// The rows affected, known once the last row has been read.
        pub fn rows_affected(&self) -> u64 {
            self.raw.rows_affected()
        }
    };
}

macro_rules! tx_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Commits. A transaction in which a statement failed is rolled back
        /// instead, and [`Error::TxRolledBack`] returned.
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

        /// Creates an empty large object and returns its OID; with `oid` 0
        /// the server chooses one.
        pub $($kw)? fn lo_create(&mut self, oid: u32) -> Result<u32> {
            $aw!(self.conn.core.scalar("SELECT lo_create($1)", &(oid,)))
        }

        /// Opens the large object `oid`. It is closed when the transaction
        /// ends, if not before.
        pub $($kw)? fn lo_open(&mut self, oid: u32, mode: LoMode) -> Result<LargeObject<'_>> {
            let fd: i32 = $aw!(self.conn.core.scalar("SELECT lo_open($1, $2)", &(oid, mode.flags())))?;
            Ok(LargeObject { conn: &mut *self.conn, fd, closed: false })
        }

        /// Deletes the large object `oid`.
        pub $($kw)? fn lo_unlink(&mut self, oid: u32) -> Result<()> {
            $aw!(self.conn.core.scalar::<i32, _>("SELECT lo_unlink($1)", &(oid,))).map(drop)
        }
    };
}

macro_rules! lo_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Reads up to `buf.len()` bytes from the current position, and
        /// returns how many: fewer only at the end of the object.
        pub $($kw)? fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
            let mut n = 0;
            while n < buf.len() {
                let want = (buf.len() - n).min(crate::tx::LO_CHUNK);
                let dst = buf.get_mut(n..).unwrap_or_default();
                let mut got = 0;
                $aw!(self.conn.core.for_each("SELECT loread($1, $2)".statement(), &(self.fd, i32::try_from(want).unwrap_or(i32::MAX)), |row| {
                    let chunk: &[u8] = row.get(0)?;
                    got = chunk.len().min(dst.len());
                    if let (Some(d), Some(c)) = (dst.get_mut(..got), chunk.get(..got)) {
                        d.copy_from_slice(c);
                    }
                    Ok(())
                }))?;
                n += got;
                if got < want {
                    break;
                }
            }
            Ok(n)
        }

        /// Writes `buf` at the current position.
        pub $($kw)? fn write(&mut self, buf: &[u8]) -> Result<usize> {
            let mut n = 0;
            for piece in buf.chunks(crate::tx::LO_CHUNK) {
                let w: i32 = $aw!(self.conn.core.scalar("SELECT lowrite($1, $2)", &(self.fd, piece)))?;
                let w = usize::try_from(w).unwrap_or(0);
                n += w;
                if w < piece.len() {
                    return Err(Error::Protocol("the server wrote less of the large object than it was sent"));
                }
            }
            Ok(n)
        }

        /// Moves the current position and returns the new one.
        pub $($kw)? fn seek(&mut self, pos: std::io::SeekFrom) -> Result<u64> {
            let (off, whence) = match pos {
                std::io::SeekFrom::Start(o) => (i64::try_from(o).map_err(|_| Error::Config("a seek past 2^63"))?, 0),
                std::io::SeekFrom::Current(o) => (o, 1),
                std::io::SeekFrom::End(o) => (o, 2),
            };
            let at: i64 = $aw!(self.conn.core.scalar("SELECT lo_lseek64($1, $2, $3)", &(self.fd, off, whence)))?;
            Ok(u64::try_from(at).unwrap_or(0))
        }

        /// The current position.
        pub $($kw)? fn tell(&mut self) -> Result<u64> {
            let at: i64 = $aw!(self.conn.core.scalar("SELECT lo_tell64($1)", &(self.fd,)))?;
            Ok(u64::try_from(at).unwrap_or(0))
        }

        /// Cuts or extends the object to `len` bytes.
        pub $($kw)? fn truncate(&mut self, len: u64) -> Result<()> {
            let len = i64::try_from(len).map_err(|_| Error::Config("a length past 2^63"))?;
            $aw!(self.conn.core.scalar::<i32, _>("SELECT lo_truncate64($1, $2)", &(self.fd, len))).map(drop)
        }

        /// Closes it; the transaction's end closes it too.
        pub $($kw)? fn close(mut self) -> Result<()> {
            self.closed = true;
            $aw!(self.conn.core.scalar::<i32, _>("SELECT lo_close($1)", &(self.fd,))).map(drop)
        }
    };
}

macro_rules! batch_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Queues a statement. An error here, such as a parameter that does
        /// not convert, is reported by `send`, and nothing is sent.
        pub $($kw)? fn add<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> &mut Self {
            if self.err.is_none() {
                let conn = self.conn.as_deref_mut().expect("present until sent");
                if let Err(e) = $aw!(conn.core.batch_add(sql, params)) {
                    self.err = Some(e);
                }
            }
            self
        }

        /// How many statements are queued.
        pub fn len(&self) -> usize {
            self.conn.as_ref().map_or(0, |c| c.core.batch_slots.len())
        }

        /// Whether nothing is queued.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Sends the batch and returns its results, to be read in order.
        pub $($kw)? fn send(mut self) -> Result<BatchResults<'c>> {
            let conn = self.conn.take().expect("present until sent");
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
        /// Statements whose results are still to be read.
        pub fn remaining(&self) -> usize {
            self.raw.remaining()
        }

        /// Reads the next statement's result through `f`, called with each
        /// row. Returns the rows affected.
        pub $($kw)? fn for_each(&mut self, f: impl FnMut(&Row<'_>) -> Result<()>) -> Result<u64> {
            $aw!(self.raw.for_each(f))
        }

        /// Reads the next statement's result and returns the rows it affected.
        pub $($kw)? fn execute(&mut self) -> Result<u64> {
            $aw!(self.raw.for_each(|_| Ok(())))
        }

        /// Reads the next statement's result, which must be exactly one row.
        pub $($kw)? fn query_one<T: FromRow>(&mut self) -> Result<T> {
            $aw!(self.raw.query_one())
        }

        /// Reads the next statement's result, one row of one column.
        pub $($kw)? fn query_scalar<T: for<'a> FromSql<'a>>(&mut self) -> Result<T> {
            $aw!(self.raw.query_scalar())
        }

        /// Reads every remaining result, returning the first error.
        pub $($kw)? fn finish(mut self) -> Result<()> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! copy_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Writes data in the COPY's own format, as it should reach the server.
        pub $($kw)? fn write_raw(&mut self, data: &[u8]) -> Result<()> {
            $aw!(self.raw.write_raw(data))
        }

        /// Writes one row of a `FORMAT binary` COPY, each value in its own
        /// type.
        pub $($kw)? fn write_row<P: Params + ?Sized>(&mut self, row: &P) -> Result<()> {
            $aw!(self.raw.write_row(row))
        }

        /// Ends the COPY and returns the rows copied.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! backup_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next archive start, piece of data, progress report or the
        /// manifest; `None` once the backup has ended, when
        /// [`end`](Self::end) is known. Data is borrowed from the read
        /// buffer until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<BackupEvent<'_>>> {
            $aw!(self.state.next(self.core))
        }

        /// The WAL position the backup starts at.
        pub fn start(&self) -> Lsn {
            self.state.start
        }

        /// The timeline the backup starts on.
        pub fn timeline(&self) -> u32 {
            self.state.timeline
        }

        /// The tablespaces the backup holds, the main data directory among
        /// them (with no OID).
        pub fn tablespaces(&self) -> &[Tablespace] {
            &self.state.tablespaces
        }

        /// The WAL position and timeline the backup ends at: what a restore
        /// must replay to. Known once [`next`](Self::next) has returned
        /// `None`.
        pub fn end(&self) -> Option<(Lsn, u32)> {
            self.state.end
        }

        /// Whether the backup has been read to its end.
        pub fn is_done(&self) -> bool {
            self.state.done
        }
    };
}

macro_rules! replication_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Waits for the next event. While it waits it reports its position
        /// to the server every status interval and answers keepalives; a
        /// server that sends nothing at all for the server timeout is an
        /// error. Rows are read in place: the event borrows the stream until
        /// the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Event<'_>> {
            match $aw!(self.state.next(&mut self.conn.core, None))? {
                Some(ev) => Ok(ev),
                None => Err(Error::Protocol("replication wait ended without an event")),
            }
        }

        /// Waits up to `timeout` for the next event; `None` if none came.
        /// The stream stays usable.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Event<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(self.state.next(&mut self.conn.core, Some(deadline)))
        }

        /// Acknowledges everything up to `lsn`, a [`Commit::position`]: the
        /// slot may let the WAL before it go, and a restart resumes after
        /// it. It reaches the server with the next status report; call
        /// [`send_status`](Self::send_status) to send it now.
        pub fn ack(&mut self, lsn: Lsn) {
            self.state.ack(lsn);
        }

        /// Reports the position received and acknowledged to the server now.
        pub $($kw)? fn send_status(&mut self) -> Result<()> {
            $aw!(self.state.send_status(&mut self.conn.core))
        }

        /// The furthest position the server has sent.
        pub fn received(&self) -> Lsn {
            self.state.received()
        }

        /// The furthest position acknowledged.
        pub fn acknowledged(&self) -> Lsn {
            self.state.acknowledged()
        }

        /// A table the stream has described, by OID.
        pub fn relation(&self, id: Oid) -> Option<&Relation> {
            self.state.relation(id)
        }

        /// Whether the stream can no longer be used.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// Reports the acknowledged position and ends the session.
        pub $($kw)? fn close(mut self) -> Result<()> {
            let r = $aw!(self.state.send_status(&mut self.conn.core));
            let c = $aw!(self.conn.core.close());
            r.and(c)
        }
    };
}
