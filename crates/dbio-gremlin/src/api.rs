//! The public API, written once for both front ends.
//!
//! The macros take the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. `Conn` and `Results` are the types of the
//! module the macros are expanded in.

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
        /// Connects with a URL: `gremlin://user:pass@host:8182/gremlin`,
        /// or `gremlins://` (also `wss://`) for TLS. The options are in
        /// [`Config`]'s `from_str`.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a Gremlin script, with values for the names it uses (`&()`
        /// for none), and returns its results as they come: the server
        /// sends them in batches, and each is read when the one before is
        /// used up. The request is one write. Results let go of part-way
        /// are read and dropped at the connection's next call.
        #[inline]
        pub $($kw)? fn submit<B: Bindings + ?Sized>(&mut self, script: &str, bindings: &B) -> Result<Results<'_>> {
            $aw!(self.core.submit(script, bindings))?;
            Ok(Results { core: &mut self.core })
        }

        /// Runs a script that must return exactly one result.
        #[inline]
        pub $($kw)? fn query_one<T: for<'a> FromValue<'a>, B: Bindings + ?Sized>(
            &mut self,
            script: &str,
            bindings: &B,
        ) -> Result<T> {
            $aw!(self.core.query_opt(script, bindings))?.ok_or(Error::NoRows)
        }

        /// Runs a script that returns at most one result.
        #[inline]
        pub $($kw)? fn query_opt<T: for<'a> FromValue<'a>, B: Bindings + ?Sized>(
            &mut self,
            script: &str,
            bindings: &B,
        ) -> Result<Option<T>> {
            $aw!(self.core.query_opt(script, bindings))
        }

        /// Runs a script and collects its results.
        pub $($kw)? fn query_all<T: for<'a> FromValue<'a>, B: Bindings + ?Sized>(
            &mut self,
            script: &str,
            bindings: &B,
        ) -> Result<Vec<T>> {
            $aw!(self.core.query_all(script, bindings))
        }

        /// Calls `f` on each result, returning how many there were; the
        /// first error `f` returns ends the calls and is returned.
        pub $($kw)? fn for_each<B: Bindings + ?Sized, F>(&mut self, script: &str, bindings: &B, f: F) -> Result<u64>
        where
            F: FnMut(Value<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(script, bindings, f))
        }

        /// Runs a script for what it does, and returns how many results it
        /// had, without reading them.
        pub $($kw)? fn execute<B: Bindings + ?Sized>(&mut self, script: &str, bindings: &B) -> Result<u64> {
            $aw!(self.core.execute(script, bindings))
        }

        /// Checks that the server answers: a WebSocket ping, and its pong.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Whether the connection is closed: by [`Conn::close`], a failure,
        /// or a server that hung up. A closed connection only returns
        /// [`Error::Closed`].
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a server that hung
        /// up; closes the connection if it did, or if results are still
        /// unread. Returns whether it is open.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Sends the WebSocket's close and closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close());
            Ok(())
        }
    };
}

macro_rules! results_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next result, or `None` after the last. The value borrows
        /// the connection's buffer until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Value<'_>>> {
            match $aw!(self.core.next())? {
                Some(at) => self.core.value(at).map(Some),
                None => Ok(None),
            }
        }

        /// The next result converted to `T`, or `None` after the last.
        #[inline]
        pub $($kw)? fn next_as<'r, T: FromValue<'r>>(&'r mut self) -> Result<Option<T>> {
            match $aw!(self.core.next())? {
                Some(at) => T::from_value(self.core.value(at)?).map(Some),
                None => Ok(None),
            }
        }
    };
}
