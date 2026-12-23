//! The public API, written once for both front ends.
//!
//! The macro takes the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. `Conn` is the type of the module the macro is
//! expanded in.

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
        /// Connects with a URL:
        /// `nebula://user:pass@host1:9669,host2:9669/space?timeout=30s`, or
        /// `nebulas://` for TLS. The hosts are tried in turn, each
        /// connection starting at the next.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs an nGQL statement, with parameters for the `$names` in it
        /// (`&()` for none), and returns its results. The statement is one
        /// write and its results one reply, read whole and kept in the
        /// connection's buffer, which the results borrow.
        #[inline]
        pub $($kw)? fn execute<P: Params + ?Sized>(&mut self, stmt: &str, params: &P) -> Result<ResultSet<'_>> {
            $aw!(self.core.execute(stmt, params))?;
            Ok(self.core.result())
        }

        /// Runs a statement that must return exactly one row.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&mut self, stmt: &str, params: &P) -> Result<R> {
            $aw!(self.core.query_opt(stmt, params))?.ok_or(Error::NoRows)
        }

        /// Runs a statement that returns at most one row.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(
            &mut self,
            stmt: &str,
            params: &P,
        ) -> Result<Option<R>> {
            $aw!(self.core.query_opt(stmt, params))
        }

        /// Runs a statement that returns exactly one row of one value.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromValue<'a>, P: Params + ?Sized>(
            &mut self,
            stmt: &str,
            params: &P,
        ) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), P>(stmt, params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each row, returning how many there were; the first
        /// error `f` returns ends the calls and is returned.
        pub $($kw)? fn for_each<P: Params + ?Sized, F>(&mut self, stmt: &str, params: &P, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(stmt, params, f))
        }

        /// Collects every row.
        pub $($kw)? fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, stmt: &str, params: &P) -> Result<Vec<R>> {
            $aw!(self.core.query_all(stmt, params))
        }

        /// Runs a statement and returns its results as the server writes
        /// them in JSON (`executeJson`), borrowed until the next call. A
        /// failed statement is not an error here: the JSON's `errors` says.
        #[inline]
        pub $($kw)? fn execute_json<P: Params + ?Sized>(&mut self, stmt: &str, params: &P) -> Result<&str> {
            $aw!(self.core.execute_json(stmt, params))
        }

        /// The last statement's results, again.
        pub fn last_result(&self) -> ResultSet<'_> {
            self.core.result()
        }

        /// Follows a tag's vertices, or an edge type's edges, by polling;
        /// see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// Checks that the session works, with a statement that touches no
        /// data: `YIELD 1`.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// The session's graph space, as the last statement left it.
        pub fn space(&self) -> &str {
            self.core.space()
        }

        /// The server's time zone: its name and its offset from UTC in
        /// seconds, as the login reported them.
        pub fn time_zone(&self) -> (&str, i32) {
            self.core.time_zone()
        }

        /// The session's id.
        pub fn session_id(&self) -> i64 {
            self.core.session_id()
        }

        /// Whether the connection is closed: by [`Conn::close`], a lost
        /// session, or a failed socket. A closed connection only returns
        /// [`Error::Closed`].
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a server that hung
        /// up; closes the connection if it did. Returns whether it is open.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Signs out, with no reply to wait for, and closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close());
            Ok(())
        }
    };
}

macro_rules! meta_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects to the meta service with a URL whose hosts are meta
        /// servers, such as `nebula://meta1:9559,meta2:9559`; the user,
        /// password and space are not used.
        pub $($kw)? fn connect(params: &str) -> Result<Meta> {
            let config: Config = params.parse()?;
            Ok(Meta { core: $aw!(MetaCore::connect_config(&config))?, config })
        }

        /// Connects to the meta service with a [`Config`] whose hosts are
        /// meta servers.
        pub $($kw)? fn connect_config(config: &Config) -> Result<Meta> {
            Ok(Meta { core: $aw!(MetaCore::connect_config(config))?, config: config.clone() })
        }

        /// The graph spaces: each one's id and name.
        pub $($kw)? fn spaces(&mut self) -> Result<Vec<(i32, String)>> {
            $aw!(self.core.spaces())
        }

        /// The space `name`.
        pub $($kw)? fn space(&mut self, name: &str) -> Result<SpaceInfo> {
            $aw!(self.core.space(name))
        }

        /// The tags of the space `space_id`, with their schemas.
        pub $($kw)? fn tags(&mut self, space_id: i32) -> Result<Vec<SchemaInfo>> {
            $aw!(self.core.schemas(space_id, false))
        }

        /// The edge types of the space `space_id`, with their schemas.
        pub $($kw)? fn edges(&mut self, space_id: i32) -> Result<Vec<SchemaInfo>> {
            $aw!(self.core.schemas(space_id, true))
        }

        /// The hosts of a kind: the storage hosts, the graph services or
        /// the meta servers.
        pub $($kw)? fn hosts(&mut self, which: HostKind) -> Result<Vec<HostInfo>> {
            $aw!(self.core.hosts(which))
        }

        /// The partitions of the space `space_id` and the hosts holding
        /// each, by partition id.
        pub $($kw)? fn parts(&mut self, space_id: i32) -> Result<Vec<PartInfo>> {
            $aw!(self.core.parts(space_id))
        }

        /// Reads every vertex of `space` that has the tag `tag`, straight
        /// from the storage hosts, a page at a time. Each row is the
        /// vertex's id (`_vid`), then the properties asked for.
        pub $($kw)? fn scan_vertices(&mut self, space: &str, tag: &str, opts: ScanOptions) -> Result<Scan> {
            Ok(Scan { core: $aw!(ScanCore::new(&mut self.core, &self.config, space, tag, false, opts))? })
        }

        /// Reads every edge of `space` of the type `edge`, a page at a
        /// time. Each row is `_src`, `_type`, `_rank` and `_dst`, then the
        /// properties asked for. An edge is read once, from its source's
        /// partition.
        pub $($kw)? fn scan_edges(&mut self, space: &str, edge: &str, opts: ScanOptions) -> Result<Scan> {
            Ok(Scan { core: $aw!(ScanCore::new(&mut self.core, &self.config, space, edge, true, opts))? })
        }

        /// Whether the connection is closed.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }
    };
}

macro_rules! scan_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next page of rows, or `None` after the last partition. It
        /// borrows the reply until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<ResultSet<'_>>> {
            $aw!(self.core.next())
        }

        /// The rows read so far.
        pub fn rows(&self) -> u64 {
            self.core.rows()
        }
    };
}

macro_rules! poll_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next change, polling until one comes.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<crate::poll::Change<'_>> {
            while !$aw!(crate::poll::fill(&mut self.conn.core, &mut self.state, None))? {}
            self.state.take(&self.conn.core)
        }

        /// Waits up to about `timeout` for the next change; `None` if none
        /// came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<crate::poll::Change<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            if !$aw!(crate::poll::fill(&mut self.conn.core, &mut self.state, Some(deadline)))? {
                return Ok(None);
            }
            self.state.take(&self.conn.core).map(Some)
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
