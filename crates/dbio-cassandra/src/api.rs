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

/// A call of the front end's own method: as it is on the blocking API.
macro_rules! now {
    ($e:expr) => {
        $e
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

        /// The native protocol version the connection speaks: 4 or 5.
        pub fn protocol_version(&self) -> u8 {
            self.core.io.version
        }

        /// Starts a batch: statements sent as one BATCH, applied together.
        pub fn batch(&mut self, kind: BatchKind) -> Batch<'_> {
            self.core.batch_start(kind);
            Batch { conn: self, err: None }
        }

        /// On ScyllaDB, the shard that serves the connection, and how many
        /// the node has.
        pub fn shard(&self) -> Option<(u16, u16)> {
            self.core.shard.map(|(s, sh)| (s, sh.shards))
        }

        /// Traces the statements that follow, or stops: each node records
        /// what it did for them in `system_traces`. [`Self::trace_id`]
        /// names the last one's trace, and [`Self::trace`] reads it.
        pub fn set_tracing(&mut self, on: bool) {
            self.core.tracing = on;
        }

        /// The trace of the last statement, if it was traced.
        pub fn trace_id(&self) -> Option<Uuid> {
            self.core.trace_id.map(Uuid)
        }

        /// Reads a trace from `system_traces`, waiting up to two seconds
        /// for the coordinator to record the request's end; a trace still
        /// unfinished then comes as it stands
        /// ([`Trace::is_complete`](crate::Trace::is_complete)).
        pub $($kw)? fn trace(&mut self, id: Uuid) -> Result<Trace> {
            $aw!(self.core.trace(id))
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

/// A ScyllaDB CDC stream's methods; `$sleep` waits on the front end's
/// clock.
macro_rules! cdc_api {
    ($($kw:ident)?; $aw:ident; $own:ident; $sleep:ident) => {
        pub(crate) $($kw)? fn open(mut conn: Conn, opts: &CdcOptions) -> Result<Self> {
            opts.check()?;
            let mut tables = Vec::with_capacity(opts.tables.len());
            for (ks, name) in &opts.tables {
                let cols: Vec<(String, String, i32)> =
                    $aw!(conn.core.query_all(COLUMNS_CQL, &(ks.as_str(), name.as_str())))?;
                tables.push(TableInfo::new(ks, name, cols)?);
            }
            if let Some(c) = opts.consistency {
                conn.core.consistency = c as u16;
            }
            Ok(CdcStream { conn, state: CdcState::new(tables, opts.start), opts: opts.clone() })
        }

        /// The next change or end of a write, reading the logs window by
        /// window and waiting the poll interval while caught up. The event
        /// borrows the stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Event<'_>> {
            while !$own!(self.fill(None))? {}
            self.state.pop().ok_or(Error::Usage("a CDC event went missing"))
        }

        /// Waits up to about `timeout` for the next event; `None` if none
        /// came. A window being read is read to its end first.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Event<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            if !$own!(self.fill(Some(deadline)))? {
                return Ok(None);
            }
            Ok(self.state.pop())
        }

        $($kw)? fn fill(&mut self, deadline: Option<std::time::Instant>) -> Result<bool> {
            loop {
                if self.state.has_ready() {
                    return Ok(true);
                }
                let moved = $own!(self.window())?;
                if self.state.has_ready() {
                    return Ok(true);
                }
                let now = std::time::Instant::now();
                let wait = match deadline {
                    Some(d) if now >= d => return Ok(false),
                    Some(d) => (d - now).min(self.opts.poll),
                    None => self.opts.poll,
                };
                if !moved {
                    $sleep!(wait);
                }
            }
        }

        /// Reads the next window of the logs, if one is due; whether it
        /// moved on.
        $($kw)? fn window(&mut self) -> Result<bool> {
            // The generation tables are written to every node before they
            // are used, and system_distributed's replication may outnumber
            // a small cluster: they are read at ONE.
            let cl = std::mem::replace(&mut self.conn.core.consistency, crate::Consistency::One as u16);
            let r = $own!(self.generations());
            self.conn.core.consistency = cl;
            let g = r?;
            let Some((_, to)) = g else { return Ok(false) };
            self.state.start_window();
            let (after, upper) = (self.state.after, min_at(to));
            let CdcState { tables, streams, win, .. } = &mut self.state;
            for (t, table) in tables.iter().enumerate() {
                for chunk in streams.chunks(crate::cdc::CHUNK * 16) {
                    win.begin(t);
                    $aw!(self.conn.core.for_each(&table.read, &(StreamIds(chunk), after, upper), |row| win.take(row)))?;
                }
            }
            // A log whose columns changed is read again, from the same
            // place, with its new ones.
            self.state.end_window(to);
            Ok(true)
        }

        /// The generations, the window due if one is, and its generation's
        /// streams.
        $($kw)? fn generations(&mut self) -> Result<Option<(u64, u64)>> {
            let CdcState { gens, .. } = &mut self.state;
            gens.clear();
            $aw!(self.conn.core.for_each(GENERATIONS_CQL, &(), |row| {
                let t: std::time::SystemTime = row.get(0)?;
                let ms = t.duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
                gens.push(ms_ticks(ms));
                Ok(())
            }))?;
            gens.sort_unstable();
            let Some((g, to)) = self.state.next_window(self.opts.confidence, self.opts.window) else {
                return Ok(None);
            };
            if self.state.streams_of != Some(g) {
                let CdcState { streams, streams_of, .. } = &mut self.state;
                streams.clear();
                *streams_of = None;
                $aw!(self.conn.core.for_each(STREAMS_CQL, &(ticks_time(g),), |row| {
                    let ids: List<'_, &[u8]> = row.get(0)?;
                    for id in ids {
                        let id = id?;
                        if id.len() != 16 {
                            return Err(Error::Usage("a CDC stream id not 16 bytes"));
                        }
                        streams.extend_from_slice(id);
                    }
                    Ok(())
                }))?;
                *streams_of = Some(g);
            }
            Ok(Some((g, to)))
        }

        /// Where the stream reads from once it has handed on every event of
        /// the window read: after this `cdc$time`, past windows with no
        /// change. `None` while events are waiting; save a
        /// [`Commit::position`](crate::cdc::Commit::position) then.
        pub fn position(&self) -> Option<CdcPosition> {
            (!self.state.has_ready()).then_some(CdcPosition(self.state.after))
        }

        /// Whether the connection is closed.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// Ends the stream and gives its connection back.
        pub fn into_conn(self) -> Conn {
            self.conn
        }
    };
}

/// A commit log stream's methods.
macro_rules! commitlog_api {
    ($($kw:ident)?; $aw:ident; $own:ident; $sleep:ident) => {
        pub(crate) $($kw)? fn open(mut conn: Conn, opts: &CommitLogOptions) -> Result<Self> {
            let state = LogState::new(opts)?;
            let schema = $aw!(conn.core.log_schema(opts))?;
            schema.check(opts)?;
            Ok(CommitLogStream { conn, state, schema, opts: opts.clone() })
        }

        /// The next change or end of a mutation, reading the segments as
        /// Cassandra syncs them and waiting the poll interval while caught
        /// up. The event borrows the stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<LogEvent<'_>> {
            while !$own!(self.fill(None))? {}
            self.state.pop(&self.schema).ok_or(Error::Usage("a commit log event went missing"))
        }

        /// Waits up to about `timeout` for the next event; `None` if none
        /// came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<LogEvent<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            if !$own!(self.fill(Some(deadline)))? {
                return Ok(None);
            }
            Ok(self.state.pop(&self.schema))
        }

        $($kw)? fn fill(&mut self, deadline: Option<std::time::Instant>) -> Result<bool> {
            loop {
                match self.state.step(&self.schema)? {
                    Step::Ready => return Ok(true),
                    Step::Schema => {
                        // A table or column it does not know: read again.
                        self.schema = $aw!(self.conn.core.log_schema(&self.opts))?;
                        self.state.retried = true;
                    }
                    Step::Wait => {
                        let wait = match deadline {
                            None => self.state.poll,
                            Some(d) => {
                                let now = std::time::Instant::now();
                                if now >= d {
                                    return Ok(false);
                                }
                                (d - now).min(self.state.poll)
                            }
                        };
                        $sleep!(wait);
                    }
                }
            }
        }

        /// Records that everything up to `position` is processed: with
        /// [`CommitLogOptions::delete_acked`], the complete segments before
        /// its segment are removed from `cdc_raw`.
        pub fn ack(&mut self, position: &CommitLogPosition) -> Result<()> {
            self.state.ack(position)
        }

        /// The position of the last commit handed on, or the one resumed
        /// after.
        pub fn position(&self) -> Option<CommitLogPosition> {
            self.state.last
        }

        /// Whether the connection is closed.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }

        /// The connection back.
        pub fn into_conn(self) -> Conn {
            self.conn
        }
    };
}

macro_rules! session_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects to the cluster with a URL: to the first host that
        /// answers, where the session reads the cluster's nodes, and then
        /// to each node as statements need it.
        pub $($kw)? fn connect(params: &str) -> Result<Session> {
            let config: Config = params.parse()?;
            Ok(Session { shared: Arc::new($aw!(Shared::connect(&config))?) })
        }

        /// Connects to the cluster with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Session> {
            Ok(Session { shared: Arc::new($aw!(Shared::connect(config))?) })
        }

        /// Runs a statement on a replica of its partition, as
        /// [`Conn::execute`] does; returns whether it was applied.
        pub $($kw)? fn execute<P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<bool> {
            $aw!(self.shared.run(cql, params, Execute))
        }

        /// Runs a query that must return exactly one row.
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<R> {
            $aw!(self.shared.run(cql, params, QueryOpt::<R>(PhantomData)))?.ok_or(Error::NoRows)
        }

        /// Runs a query that returns at most one row.
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<Option<R>> {
            $aw!(self.shared.run(cql, params, QueryOpt::<R>(PhantomData)))
        }

        /// Runs a query that returns exactly one row of one column.
        pub $($kw)? fn query_scalar<R: for<'a> FromCql<'a>, P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<R> {
            match $aw!(self.shared.run(cql, params, QueryOpt::<(R,)>(PhantomData))) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Collects every row.
        pub $($kw)? fn query_all<R: FromRow, P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<Vec<R>> {
            $aw!(self.shared.run(cql, params, QueryAll::<R>(PhantomData)))
        }

        /// Calls `f` on each row, every page of them, returning how many
        /// there were. Once `f` has had a row, a failure is returned rather
        /// than the query run again elsewhere.
        pub $($kw)? fn for_each<P: Params + ?Sized, F>(&self, cql: &str, params: &P, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.shared.run(cql, params, ForEach { f, seen: false }))
        }

        /// A connection to the best node for `cql` with `params`, a replica
        /// of their partition if the session knows it: to read rows as they
        /// come with [`Conn::query`], or to send a batch. It goes back to
        /// the session when dropped.
        pub $($kw)? fn conn_for<P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<SessionConn> {
            $aw!(self.shared.conn_for(cql, params))
        }

        /// A connection to any node.
        pub $($kw)? fn conn(&self) -> Result<SessionConn> {
            $aw!(self.shared.conn_for("", &()))
        }

        /// Runs a statement with tracing on and returns its trace's id;
        /// [`Self::trace`] reads it.
        pub $($kw)? fn execute_traced<P: Params + ?Sized>(&self, cql: &str, params: &P) -> Result<Uuid> {
            $aw!(self.shared.run(cql, params, Traced))?.map(Uuid).ok_or(Error::Protocol("the node sent no trace"))
        }

        /// Traces every statement the session runs, or stops.
        pub fn set_tracing(&self, on: bool) {
            self.shared.tracing.store(on, std::sync::atomic::Ordering::Relaxed);
        }

        /// Reads a trace, as [`Conn::trace`] does.
        pub $($kw)? fn trace(&self, id: Uuid) -> Result<Trace> {
            $aw!(self.shared.run("SELECT", &(), ReadTrace(id)))
        }

        /// How many statements were sent to a second node because the first
        /// had not answered within the
        /// [speculative delay](crate::Config::speculative_execution).
        pub fn speculative_executions(&self) -> u64 {
            self.shared.speculative.load(std::sync::atomic::Ordering::Relaxed)
        }

        /// The nodes the session knows, as the cluster last described them.
        pub fn nodes(&self) -> Vec<Node> {
            self.shared.nodes()
        }

        /// The nodes that hold the partition `params` name for `cql`, as the
        /// session routes it: empty until the session has run the statement
        /// once, or if it cannot tell.
        pub fn replicas<P: Params + ?Sized>(&self, cql: &str, params: &P) -> Vec<Node> {
            self.shared.replicas(cql, params)
        }

        /// Closes every connection; statements fail with
        /// [`Error::Closed`] after.
        pub fn close(&self) {
            self.shared.close();
        }
    };
}
