//! The public API, written once for both front ends.
//!
//! Each macro takes the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. The types the methods name (`Conn`, `Rows`,
//! `Transaction`) are the ones of the module the macro is expanded in.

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

/// A blocking call, as it is.
macro_rules! now {
    ($e:expr) => {
        $e
    };
}

/// The methods a connection and a transaction share: queries.
macro_rules! query_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Runs a query and returns its records, fetched batch by batch
        /// (`fetch_size` at a time) as they are read. The query and the
        /// first batch's request go in one write.
        #[inline]
        pub $($kw)? fn query<P: Params + ?Sized>(&mut self, cypher: &str, params: &P) -> Result<Rows<'_>> {
            let core = &mut self.conn_mut().core;
            $aw!(core.query(cypher, params, None))?;
            Ok(Rows { core })
        }

        /// Runs a query whose records are not wanted and returns its
        /// summary: what it changed. Its records are discarded by the
        /// server, unsent.
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, cypher: &str, params: &P) -> Result<Summary> {
            $aw!(self.conn_mut().core.execute(cypher, params, None))
        }

        /// Runs a query that must return exactly one record.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&mut self, cypher: &str, params: &P) -> Result<R> {
            $aw!(self.conn_mut().core.query_opt(cypher, params))?.ok_or(Error::NoRows)
        }

        /// Runs a query that returns at most one record.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(
            &mut self,
            cypher: &str,
            params: &P,
        ) -> Result<Option<R>> {
            $aw!(self.conn_mut().core.query_opt(cypher, params))
        }

        /// Runs a query that returns exactly one record of one value.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromBolt<'a>, P: Params + ?Sized>(
            &mut self,
            cypher: &str,
            params: &P,
        ) -> Result<R> {
            match $aw!(self.conn_mut().core.query_opt::<(R,), P>(cypher, params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each record, returning how many there were; the
        /// first error `f` returns ends the calls and is returned.
        pub $($kw)? fn for_each<P: Params + ?Sized, F>(&mut self, cypher: &str, params: &P, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.conn_mut().core.for_each(cypher, params, f))
        }

        /// Collects every record.
        pub $($kw)? fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, cypher: &str, params: &P) -> Result<Vec<R>> {
            $aw!(self.conn_mut().core.query_all(cypher, params))
        }

        /// The summary of the last query whose records were all read.
        pub fn summary(&self) -> Summary {
            self.conn_ref().core.summary()
        }
    };
}

macro_rules! conn_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects with a URL (`bolt://user:pass@host:7687/database`,
        /// `neo4j://`, and `+s` or `+ssc` for TLS).
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        #[inline]
        fn conn_mut(&mut self) -> &mut Conn {
            self
        }

        #[inline]
        fn conn_ref(&self) -> &Conn {
            self
        }

        query_api!($($kw)?; $aw);

        /// Runs an auto-commit query with settings of its own: database,
        /// bookmarks, read-only mode, timeout, metadata, impersonation.
        pub $($kw)? fn query_with<P: Params + ?Sized>(
            &mut self,
            cypher: &str,
            params: &P,
            config: &TxConfig<'_>,
        ) -> Result<Rows<'_>> {
            $aw!(self.core.query(cypher, params, Some(config)))?;
            Ok(Rows { core: &mut self.core })
        }

        /// [`Conn::execute`] with settings of its own, as
        /// [`Conn::query_with`].
        pub $($kw)? fn execute_with<P: Params + ?Sized>(
            &mut self,
            cypher: &str,
            params: &P,
            config: &TxConfig<'_>,
        ) -> Result<Summary> {
            $aw!(self.core.execute(cypher, params, Some(config)))
        }

        /// Starts a transaction. BEGIN is sent with its first query, so it
        /// costs no round trip of its own. Dropped without a commit, it
        /// rolls back.
        pub $($kw)? fn begin(&mut self) -> Result<Transaction<'_>> {
            $aw!(self.core.begin(&TxConfig::default()))?;
            Ok(Transaction { conn: self })
        }

        /// Starts a transaction with settings.
        pub $($kw)? fn begin_with(&mut self, config: &TxConfig<'_>) -> Result<Transaction<'_>> {
            $aw!(self.core.begin(config))?;
            Ok(Transaction { conn: self })
        }

        /// The bookmark of the last transaction committed on the
        /// connection, to give a later one on another connection, so it
        /// sees its writes. Empty before any.
        pub fn last_bookmark(&self) -> &str {
            self.core.last_bookmark()
        }

        /// The server's agent string, such as `Neo4j/5.26.0`.
        pub fn server_agent(&self) -> &str {
            self.core.server_agent()
        }

        /// The Bolt version agreed on, as (major, minor).
        pub fn protocol_version(&self) -> (u8, u8) {
            self.core.protocol_version()
        }

        /// Whether a transaction is open.
        pub fn in_transaction(&self) -> bool {
            self.core.in_tx()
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

        /// Makes a round trip: RESET.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Says GOODBYE and closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close())
        }
    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next record, or `None` after the last; the next batch is
        /// fetched when one ends.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            if $aw!(self.core.next_row())? {
                Ok(Some(self.core.row()))
            } else {
                Ok(None)
            }
        }

        /// The result's field names.
        pub fn columns(&self) -> Columns<'_> {
            self.core.columns()
        }

        /// Reads to the end and returns the summary.
        pub $($kw)? fn finish(self) -> Result<Summary> {
            $aw!(self.core.finish())
        }
    };
}

macro_rules! tx_api {
    ($($kw:ident)?; $aw:ident) => {
        #[inline]
        fn conn_mut(&mut self) -> &mut Conn {
            self.conn
        }

        #[inline]
        fn conn_ref(&self) -> &Conn {
            self.conn
        }

        query_api!($($kw)?; $aw);

        /// Commits. Records not read are discarded first.
        pub $($kw)? fn commit(self) -> Result<()> {
            $aw!(self.conn.core.end_tx(true))
        }

        /// Rolls back.
        pub $($kw)? fn rollback(self) -> Result<()> {
            $aw!(self.conn.core.end_tx(false))
        }

        /// The bookmark of the last transaction committed on the
        /// connection.
        pub fn last_bookmark(&self) -> &str {
            self.conn.core.last_bookmark()
        }
    };
}

/// The body of `execute_write` and `execute_read`: `f` runs in a
/// transaction, committed when it returns `Ok`, and run again in a new one
/// after a transient error, until `max_retry_time` has passed.
macro_rules! retry_body {
    ($conn:expr, $read:expr, $f:ident, $call:ident, $sleep:ident) => {{
        let conn = $conn;
        let start = std::time::Instant::now();
        let max = conn.core.max_retry_time;
        let mut delay = crate::retry::FIRST_DELAY;
        let mut seed = crate::retry::seed(start);
        loop {
            let config = TxConfig { read_only: $read, ..TxConfig::default() };
            let r = match $call!(conn.begin_with(&config)) {
                Ok(mut tx) => match $call!($f(&mut tx)) {
                    Ok(v) => $call!(tx.commit()).map(|()| v),
                    // Dropped, it rolls back.
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            };
            match r {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let spent = start.elapsed();
                    if !e.is_retryable() || conn.is_closed() || spent >= max {
                        return Err(e);
                    }
                    let wait = crate::retry::jitter(delay, &mut seed).min(max - spent);
                    $sleep!(wait);
                    delay = (delay * 2).min(crate::retry::MAX_DELAY);
                }
            }
        }
    }};
}
