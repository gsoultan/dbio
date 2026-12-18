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

        /// The last statement's results, again.
        pub fn last_result(&self) -> ResultSet<'_> {
            self.core.result()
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
