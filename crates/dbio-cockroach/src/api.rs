//! The retry loop and the read in the past, written once for both front
//! ends. Each macro takes the macro that finishes a call: [`now!`] for the
//! blocking API, whose calls return at once, [`awaiting!`] for kinetio's,
//! and the one that sleeps.

/// A blocking call: already done.
macro_rules! now {
    ($e:expr) => {
        $e
    };
}

/// Awaits a call.
#[cfg(feature = "kinetio")]
macro_rules! awaiting {
    ($e:expr) => {
        $e.await
    };
}

/// The body of `execute_tx`: `$conn` a connection, `$opts` its transaction's
/// options, `$f` the function, `$retrier` the bound.
macro_rules! execute_tx_body {
    ($conn:expr, $opts:expr, $retrier:expr, $f:ident, $aw:ident, $sleep:ident) => {{
        let mut tx = $aw!($conn.transaction_with($opts)).map_err(|e| TxError::Failed(E::from(e)))?;
        $aw!(tx.batch_execute(SAVEPOINT)).map_err(|e| TxError::Failed(E::from(e)))?;
        let mut retries = 0u32;
        loop {
            let err = match $aw!($f(&mut tx)) {
                Ok(v) => match $aw!(tx.batch_execute(RELEASE)) {
                    // Committed; this only settles the transaction's bookkeeping.
                    Ok(()) => return $aw!(tx.commit()).map(|()| v).map_err(|e| TxError::Failed(E::from(e))),
                    Err(e) => release_failed::<E>(e)?,
                },
                Err(e) => e,
            };
            // Anything else ends it here; dropping `tx` rolls it back.
            if !is_retryable(&err) {
                return Err(TxError::Failed(err));
            }
            if retries >= $retrier.max_retries {
                return Err(TxError::RetryLimit { retries, last: err });
            }
            $aw!(tx.batch_execute(ROLLBACK_TO)).map_err(|e| TxError::Failed(E::from(e)))?;
            if let Some(d) = backoff(retries) {
                $sleep!(d);
            }
            retries += 1;
        }
    }};
}

/// The body of `read_as_of`.
macro_rules! read_as_of_body {
    ($conn:expr, $at:expr, $f:ident, $aw:ident) => {{
        // The time rides in the BEGIN, which goes with the first statement:
        // no round trip of its own. A bounded staleness read cannot be a
        // transaction's, so the server is left to say so.
        let as_of = $at.in_begin();
        let opts = TxOptions { read_only: true, as_of, ..TxOptions::default() };
        let mut tx = $aw!($conn.transaction_with(opts))?;
        if as_of.is_none() {
            $aw!(tx.batch_execute(StackStr::set_transaction($at).as_str()))?;
        }
        let v = $aw!($f(&mut tx))?;
        $aw!(tx.commit())?;
        Ok(v)
    }};
}

/// The changefeed stream's methods, for both front ends: `$conn` is the
/// front end's connection type.
macro_rules! changefeed_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Opens a changefeed on a connection of its own to `config`: reads
        /// each table's primary key and column families, then starts the
        /// feed. See [`changefeed`](crate::changefeed).
        pub $($kw)? fn open(config: &Config, opts: &ChangefeedOptions) -> Result<Self> {
            if opts.tables.is_empty() {
                return Err(Error::Config("a changefeed needs a table to watch"));
            }
            let mut conn = $aw!(Conn::connect_config(config))?;
            let mut tables = Vec::with_capacity(opts.tables.len());
            for t in &opts.tables {
                let (mut db, schema, name): (String, String, String) =
                    $aw!(conn.query_one(TABLE_SQL, &(t.as_str(),)))?;
                let parts: Vec<&str> = t.split('.').collect();
                if let [d, _, _] = parts.as_slice() {
                    d.trim_matches('"').clone_into(&mut db);
                }
                let key: Vec<(String,)> = $aw!(conn.query_all(KEY_SQL, &(schema.as_str(), name.as_str())))?;
                let create: String = $aw!(conn.query_scalar(
                    format!("SELECT create_statement FROM [SHOW CREATE TABLE {}]", quote_name(t)).as_str(),
                    &()
                ))?;
                let key = key.into_iter().map(|(k,)| k).collect();
                tables.push(TableInfo::new(&db, &schema, &name, key, first_family(&create)));
            }
            let after = match opts.start {
                Start::After(h) => Some(h),
                _ => None,
            };
            let mut state = FeedState::new(tables, after);
            let rows = $aw!(Self::start(conn, opts, &mut state))?;
            Ok(Self {
                rows: Some(rows),
                state,
                config: config.clone(),
                opts: opts.clone(),
                last_recv: std::time::Instant::now(),
            })
        }

        /// Opens [`open`](Self::open) with a URL or key=value connection
        /// string.
        pub $($kw)? fn connect(params: &str, opts: &ChangefeedOptions) -> Result<Self> {
            let config: Config = params.parse()?;
            $aw!(Self::open(&config, opts))
        }

        $($kw)? fn start(mut conn: Conn, opts: &ChangefeedOptions, state: &mut FeedState) -> Result<RowStream> {
            let start = if state.resolved == Hlc::default() { opts.start.clone() } else { Start::After(state.resolved) };
            let now: Option<String> = match start {
                Start::Now => Some($aw!(conn.query_scalar("SELECT cluster_logical_timestamp()::STRING", &()))?),
                _ => None,
            };
            let sql = create_sql(opts, &start, now.as_deref());
            $aw!(conn.query_stream(sql.as_str(), &()))
        }

        /// The next change, or the resolved timestamp after the changes it
        /// covers. A feed that sends nothing, not even a resolved timestamp,
        /// for the [server timeout](ChangefeedOptions::server_timeout) is
        /// broken: it is started again (see [`ChangefeedOptions::restart`])
        /// or an error.
        /// The event borrows the stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Event<'_>> {
            while !$aw!(self.fill(None))? {}
            self.state.pop().ok_or(Error::Protocol("a changefeed event went missing"))
        }

        /// Waits up to `timeout` for the next event; `None` if none was
        /// ready in time. The stream stays usable.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Event<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            if !$aw!(self.fill(Some(deadline)))? {
                return Ok(None);
            }
            Ok(self.state.pop())
        }

        /// Reads the feed until an event is ready (`true`) or `deadline`
        /// passes (`false`).
        $($kw)? fn fill(&mut self, deadline: Option<std::time::Instant>) -> Result<bool> {
            loop {
                if self.state.has_ready() {
                    return Ok(true);
                }
                let limit = self.last_recv + self.opts.silence();
                let until = deadline.map_or(limit, |d| d.min(limit));
                let broken = match self.rows.as_mut() {
                    None => Error::Closed,
                    Some(rows) => {
                        let got = match $aw!(rows.next_timeout(until.saturating_duration_since(std::time::Instant::now()))) {
                            Ok(Some(row)) => Some(self.state.take(row.raw(0), row.raw(1), row.raw(2))),
                            Ok(None) => None,
                            Err(e) => Some(Err(e)),
                        };
                        match got {
                            Some(Ok(_)) => {
                                self.last_recv = std::time::Instant::now();
                                continue;
                            }
                            Some(Err(Error::Protocol(what))) => {
                                // The feed sent something it should not: not
                                // a break to start again from.
                                self.rows = None;
                                return Err(Error::Protocol(what));
                            }
                            Some(Err(e)) => e,
                            None if rows.is_done() => Error::Protocol("the changefeed ended"),
                            None if std::time::Instant::now() >= limit => Error::Io(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "the changefeed sent nothing, not even a resolved timestamp",
                            )),
                            None => return Ok(false),
                        }
                    }
                };
                // Broken: start again from the last resolved timestamp, once
                // per feed that sent something.
                self.rows = None;
                if !self.opts.restart || !self.state.fresh {
                    return Err(broken);
                }
                self.state.restarted();
                let conn = $aw!(Conn::connect_config(&self.config))?;
                self.rows = Some($aw!(Self::start(conn, &self.opts, &mut self.state))?);
                self.last_recv = std::time::Instant::now();
            }
        }

        /// The last resolved timestamp handed on, or the one the stream
        /// started after.
        pub fn resolved(&self) -> Hlc {
            self.state.resolved
        }

        /// Whether the feed's connection is closed (a broken feed that is
        /// not started again).
        pub fn is_closed(&self) -> bool {
            self.rows.as_ref().is_none_or(|r| r.is_closed())
        }

        /// Ends the feed and closes its connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            match self.rows.take() {
                Some(r) => $aw!(r.close()),
                None => Ok(()),
            }
        }
    };
}
