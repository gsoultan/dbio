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

        /// The notifications of the last query whose records were all
        /// read: warnings such as a cartesian product or an unknown label.
        /// Empty for most queries, and nothing is allocated then.
        pub fn notifications(&self) -> &[crate::Notification] {
            self.conn_ref().core.notifications()
        }

        /// The plan of the last `EXPLAIN` query, or the profile of the last
        /// `PROFILE` one, once its records were all read.
        pub fn plan(&self) -> Option<&crate::Plan> {
            self.conn_ref().core.plan()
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

        /// Logs in again on this connection as another user (Bolt 5.1 on,
        /// Neo4j 5.5 on): LOGOFF and LOGON in one write. A refused login
        /// closes the connection.
        pub $($kw)? fn reauth(&mut self, user: &str, password: &str) -> Result<()> {
            $aw!(self.core.reauth(crate::conn::Auth::Basic { user, password, realm: "" }))
        }

        /// [`Conn::reauth`] with a bearer token.
        pub $($kw)? fn reauth_bearer(&mut self, token: &str) -> Result<()> {
            $aw!(self.core.reauth(crate::conn::Auth::Bearer(token)))
        }

        /// Asks the server which members serve `database` (empty: the
        /// user's home database) for writes, reads and routing.
        pub $($kw)? fn route(&mut self, database: &str) -> Result<crate::RoutingTable> {
            $aw!(self.core.route(database, &[]))
        }

        /// [`Conn::route`], after the transactions `bookmarks` name.
        pub $($kw)? fn route_after(&mut self, database: &str, bookmarks: &[&str]) -> Result<crate::RoutingTable> {
            $aw!(self.core.route(database, bookmarks))
        }

        /// The `host:port` the connection was made to.
        pub fn address(&self) -> &str {
            &self.core.address
        }

        /// Follows a label's nodes, or a type's relationships, by polling;
        /// see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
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

/// A cluster driver's methods, for both front ends: `Conn` and
/// `Transaction` are the front end's.
macro_rules! cluster_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects through a cluster's router (a `neo4j://` URL) and reads
        /// the routing table of the home database.
        pub $($kw)? fn connect(url: &str) -> Result<Cluster> {
            let config: Config = url.parse()?;
            $aw!(Self::connect_config(&config))
        }

        /// [`Cluster::connect`] with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Cluster> {
            let mut c = Cluster { routing: Routing::new(config.clone()) };
            $aw!(c.refresh(""))?;
            Ok(c)
        }

        /// How many idle connections are kept, all members together.
        pub fn max_idle(&mut self, n: usize) -> &mut Self {
            self.routing.max_idle = n;
            self
        }

        /// The routing table of `database` (empty: the home database),
        /// asked again once its time to live has passed.
        pub $($kw)? fn routing_table(&mut self, database: &str) -> Result<RoutingTable> {
            if self.routing.table(database).is_none() {
                $aw!(self.refresh(database))?;
            }
            self.routing.table(database).cloned().ok_or(Error::Usage("no routing table"))
        }

        /// Reads the routing table of `database` again, from its routers
        /// in turn, then from the seed.
        pub $($kw)? fn refresh(&mut self, database: &str) -> Result<()> {
            let mut last = Error::Usage("no router answered");
            for addr in self.routing.routers(database) {
                let mut conn = match $aw!(self.conn_to(&addr)) {
                    Ok(c) => c,
                    Err(e) => {
                        last = e;
                        continue;
                    }
                };
                let bm = self.routing.bookmark.clone();
                let bookmarks: &[&str] = if bm.is_empty() { &[] } else { &[bm.as_str()] };
                match $aw!(conn.route_after(database, bookmarks)) {
                    Ok(t) => {
                        self.routing.store(database, t);
                        self.release(conn);
                        return Ok(());
                    }
                    // A refused login or an unknown database is the same on
                    // every router.
                    Err(e) if e.as_db().is_some_and(|d| d.is_security() || d.code.ends_with("DatabaseNotFound")) => {
                        return Err(e);
                    }
                    Err(e) => last = e,
                }
            }
            Err(last)
        }

        /// An idle connection to `addr` that still looks alive, or a new one.
        $($kw)? fn conn_to(&mut self, addr: &str) -> Result<Conn> {
            while let Some(i) = self.routing.idle.iter().position(|c| c.core.address == addr) {
                let mut c = self.routing.idle.swap_remove(i);
                if c.check_conn() {
                    return Ok(c);
                }
            }
            let config = self.routing.config_for(addr)?;
            $aw!(Conn::connect_config(&config))
        }

        /// A connection to a member that serves `database` for `mode`:
        /// round robin over its readers, or its writer. Members that do not
        /// answer are dropped from the table, which is read again when no
        /// member is left. Give it back with [`Cluster::release`]. Once the
        /// table is read and a connection idles, nothing is allocated.
        pub $($kw)? fn acquire(&mut self, mode: AccessMode, database: &str) -> Result<Conn> {
            let mut refreshed = false;
            let mut last = Error::Usage("the cluster has no member for that access mode");
            for _ in 0..64 {
                let (list, index) = match self.routing.pick(database, mode, |c: &Conn| c.core.address.as_str()) {
                    crate::cluster::Pick::NoTable => {
                        $aw!(self.refresh(database))?;
                        refreshed = true;
                        continue;
                    }
                    crate::cluster::Pick::NoMember if refreshed => return Err(last),
                    crate::cluster::Pick::NoMember => {
                        self.routing.expire(database);
                        continue;
                    }
                    crate::cluster::Pick::Member { idle: Some(i), list, index } => {
                        let mut c = self.routing.idle.swap_remove(i);
                        if c.check_conn() {
                            return Ok(c);
                        }
                        (list, index)
                    }
                    crate::cluster::Pick::Member { list, index, .. } => (list, index),
                };
                let addr = self.routing.picked(database, list, index).unwrap_or_default().to_string();
                match $aw!(self.conn_to(&addr)) {
                    Ok(c) => return Ok(c),
                    Err(e) if e.as_db().is_some_and(|d| d.is_security()) => return Err(e),
                    Err(e) => {
                        self.routing.forget(&addr);
                        last = e;
                    }
                }
            }
            Err(last)
        }

        /// Takes a connection back, to keep idle if it is still good.
        pub fn release(&mut self, conn: Conn) {
            let b = conn.last_bookmark();
            if !b.is_empty() && b != self.routing.bookmark {
                self.routing.bookmark.clear();
                self.routing.bookmark.push_str(b);
            }
            if !conn.is_closed() && !conn.in_transaction() && self.routing.idle.len() < self.routing.max_idle {
                self.routing.idle.push(conn);
            }
        }

        /// The bookmark of the last transaction committed through the
        /// cluster; each transaction starts from it, so it sees what the
        /// ones before wrote, whichever member ran them.
        pub fn last_bookmark(&self) -> &str {
            &self.routing.bookmark
        }
    };
}

/// The body of a cluster's `execute_write` and `execute_read`.
macro_rules! cluster_retry_body {
    ($self:expr, $mode:expr, $db:expr, $f:ident, $aw:ident, $sleep:ident) => {{
        let start = std::time::Instant::now();
        let max = $self.routing.seed.max_retry_time;
        let mut delay = crate::retry::FIRST_DELAY;
        let mut seed = crate::retry::seed(start);
        loop {
            let r = match $aw!($self.acquire($mode, $db)) {
                Ok(mut conn) => {
                    let r = {
                        let bm = [$self.routing.bookmark.as_str()];
                        let config = TxConfig {
                            read_only: $mode == AccessMode::Read,
                            database: (!$db.is_empty()).then_some($db),
                            bookmarks: if bm[0].is_empty() { &[] } else { &bm },
                            ..TxConfig::default()
                        };
                        match $aw!(conn.begin_with(&config)) {
                            Ok(mut tx) => match $aw!($f(&mut tx)) {
                                Ok(v) => $aw!(tx.commit()).map(|()| v),
                                Err(e) => Err(e),
                            },
                            Err(e) => Err(e),
                        }
                    };
                    if let Err(e) = &r {
                        // Only on the way to a retry: the address is copied.
                        let addr = conn.core.address.clone();
                        if crate::cluster::lost_leader(e) {
                            $self.routing.forget_writer($db, &addr);
                            $self.routing.expire($db);
                        } else if crate::cluster::unavailable(e) {
                            $self.routing.forget(&addr);
                        }
                    }
                    $self.release(conn);
                    r
                }
                Err(e) => Err(e),
            };
            match r {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let spent = start.elapsed();
                    let again = e.is_retryable() || crate::cluster::unavailable(&e);
                    if !again || spent >= max {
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

        /// The connection, to query between polls.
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
