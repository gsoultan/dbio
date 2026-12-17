//! The public API, written once for both front ends.
//!
//! Each macro takes the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. The types the methods name (`Conn`, `Pipeline`,
//! `Replies`, `Subscriber`) are the ones of the module the macro is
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
        /// Connects with a URL: `redis://[user[:password]@]host[:port][/db][?options]`,
        /// `rediss://` for TLS, `unix:///path/to/redis.sock`; see [`Config`].
        pub $($kw)? fn connect(url: &str) -> Result<Conn> {
            let config: Config = url.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Runs a command and converts its reply: one write, one round trip.
        /// `T` may borrow the reply (`&str`, `&[u8]`, [`Reply`]), which then
        /// allocates nothing, or own it (`String`, `Vec<T>`, ...).
        ///
        /// ```no_run
        /// # fn demo(conn: &mut dbio_redis::Conn) -> dbio_redis::Result<()> {
        /// conn.cmd::<(), _>(&("SET", "greeting", "hello"))?;
        /// let n: i64 = conn.cmd(&("INCRBY", "counter", 5))?;
        /// let keys = ["a", "b", "c"];
        /// let values: dbio_redis::Reply = conn.cmd(&("MGET", &keys[..]))?;
        /// for v in values.iter() {
        ///     let v: Option<&str> = v.to()?;
        /// }
        /// # Ok(()) }
        /// ```
        #[inline]
        pub $($kw)? fn cmd<'c, T: FromReply<'c>, A: Args + ?Sized>(&'c mut self, args: &A) -> Result<T> {
            $aw!(self.core.cmd(args))
        }

        /// `GET key`: `None` if there is no such key.
        #[inline]
        pub $($kw)? fn get<'c, T: FromReply<'c>, K: ToArg>(&'c mut self, key: K) -> Result<Option<T>> {
            $aw!(self.core.cmd(&("GET", ArgRef(&key))))
        }

        /// `SET key value`.
        #[inline]
        pub $($kw)? fn set<K: ToArg, V: ToArg>(&mut self, key: K, value: V) -> Result<()> {
            $aw!(self.core.cmd(&("SET", ArgRef(&key), ArgRef(&value))))
        }

        /// `SET key value PX ttl`: set with an expiry, in milliseconds.
        #[inline]
        pub $($kw)? fn set_ex<K: ToArg, V: ToArg>(
            &mut self,
            key: K,
            value: V,
            ttl: Duration,
        ) -> Result<()> {
            let ms = ttl.as_millis().clamp(1, i64::MAX as u128) as u64;
            $aw!(self.core.cmd(&("SET", ArgRef(&key), ArgRef(&value), "PX", ms)))
        }

        /// `DEL key...`: how many keys were removed.
        #[inline]
        pub $($kw)? fn del<A: Args + ?Sized>(&mut self, keys: &A) -> Result<u64> {
            $aw!(self.core.cmd(&("DEL", keys)))
        }

        /// `EXISTS key...`: how many of the keys exist.
        #[inline]
        pub $($kw)? fn exists<A: Args + ?Sized>(&mut self, keys: &A) -> Result<u64> {
            $aw!(self.core.cmd(&("EXISTS", keys)))
        }

        /// `INCRBY key by`: the value after.
        #[inline]
        pub $($kw)? fn incr<K: ToArg>(&mut self, key: K, by: i64) -> Result<i64> {
            $aw!(self.core.cmd(&("INCRBY", ArgRef(&key), by)))
        }

        /// `PEXPIRE key ttl`: whether the key exists to expire.
        #[inline]
        pub $($kw)? fn expire<K: ToArg>(&mut self, key: K, ttl: Duration) -> Result<bool> {
            let ms = ttl.as_millis().min(i64::MAX as u128) as u64;
            $aw!(self.core.cmd(&("PEXPIRE", ArgRef(&key), ms)))
        }

        /// `PUBLISH channel message`: how many subscribers received it.
        #[inline]
        pub $($kw)? fn publish<C: ToArg, M: ToArg>(&mut self, channel: C, message: M) -> Result<u64> {
            $aw!(self.core.cmd(&("PUBLISH", ArgRef(&channel), ArgRef(&message))))
        }

        /// `PING`: a round trip that checks the connection.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.cmd(&("PING",)))
        }

        /// Starts a pipeline: commands queued and sent in one write, their
        /// replies read in one round trip. Each runs on its own; see
        /// [`Conn::transaction`] for all or none.
        pub $($kw)? fn pipeline(&mut self) -> Result<Pipeline<'_>> {
            let mark = $aw!(self.core.pipe_start(false))?;
            Ok(Pipeline { conn: Some(self), mark, n: 0, atomic: false, err: None })
        }

        /// Starts a transaction: a pipeline between `MULTI` and `EXEC`, run
        /// by the server as one, in one round trip. A command the server
        /// refuses as it is queued, or a key watched with `WATCH` that
        /// changed, runs none of them: [`Error::TxAborted`].
        pub $($kw)? fn transaction(&mut self) -> Result<Pipeline<'_>> {
            let mark = $aw!(self.core.pipe_start(true))?;
            Ok(Pipeline { conn: Some(self), mark, n: 0, atomic: true, err: None })
        }

        /// Turns the connection into a subscriber for pub/sub. Dropping it
        /// unsubscribes from everything (RESP3), or closes the connection
        /// (RESP2, where a subscriber cannot run other commands).
        pub $($kw)? fn subscriber(&mut self) -> Result<Subscriber<'_>> {
            $aw!(self.core.check())?;
            Ok(Subscriber { conn: self })
        }

        /// 3 if the connection speaks RESP3, 2 if RESP2.
        pub fn protocol(&self) -> u8 {
            if self.core.resp3 { 3 } else { 2 }
        }

        /// The server's version, as `HELLO` reports it; empty over RESP2.
        pub fn server_version(&self) -> &str {
            &self.core.version
        }

        /// Whether the connection was closed, by [`Conn::close`] or after an
        /// error that left it unusable.
        pub fn is_closed(&self) -> bool {
            self.core.broken
        }

        /// Whether the connection looks usable, with no round trip: nothing
        /// unread on the socket and no hang-up seen. Marks it closed if not.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Sends `QUIT` and closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close())
        }
    };
}

macro_rules! pipeline_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Queues a command. Nothing is sent until [`Pipeline::send`].
        #[inline]
        pub fn cmd<A: Args + ?Sized>(&mut self, args: &A) -> &mut Self {
            if let (Some(conn), None) = (self.conn.as_deref_mut(), &self.err) {
                match conn.core.push(args) {
                    Ok(()) => self.n += 1,
                    Err(e) => self.err = Some(e),
                }
            }
            self
        }

        /// How many commands are queued.
        pub fn len(&self) -> usize {
            self.n as usize
        }

        /// Whether no command is queued.
        pub fn is_empty(&self) -> bool {
            self.n == 0
        }

        /// Sends the commands in one write. For a transaction, every reply
        /// is read before this returns; otherwise they are read as they are
        /// asked for.
        pub $($kw)? fn send(mut self) -> Result<Replies<'c>> {
            let Some(conn) = self.conn.take() else { return Err(Error::Closed) };
            if let Some(e) = self.err.take() {
                conn.core.io.wbuf.truncate(self.mark);
                return Err(e);
            }
            let raw = $aw!(conn.core.pipe_send(self.mark, self.n, self.atomic))?;
            Ok(Replies { raw })
        }
    };
}

macro_rules! replies_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next command's reply, converted; an error reply is
        /// [`Error::Server`] and leaves the rest to read.
        #[inline]
        pub $($kw)? fn next<'r, T: FromReply<'r>>(&'r mut self) -> Result<T> {
            match $aw!(self.raw.next())? {
                Some(r) => T::from_reply(r),
                None => Err(Error::Usage("every reply was read already")),
            }
        }

        /// How many replies are left.
        pub fn remaining(&self) -> usize {
            self.raw.left as usize
        }

        /// Reads the replies left; the first error among them, if any.
        pub $($kw)? fn finish(mut self) -> Result<()> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! subscriber_api {
    ($($kw:ident)?; $aw:ident) => {
        /// `SUBSCRIBE channel...`. The confirmations come as messages.
        pub $($kw)? fn subscribe<A: Args + ?Sized>(&mut self, channels: &A) -> Result<()> {
            $aw!(self.conn.core.sub_send("SUBSCRIBE", channels, SUB_CHANNELS, true))
        }

        /// `PSUBSCRIBE pattern...`.
        pub $($kw)? fn psubscribe<A: Args + ?Sized>(&mut self, patterns: &A) -> Result<()> {
            $aw!(self.conn.core.sub_send("PSUBSCRIBE", patterns, SUB_PATTERNS, true))
        }

        /// `SSUBSCRIBE shardchannel...` (Redis 7).
        pub $($kw)? fn ssubscribe<A: Args + ?Sized>(&mut self, channels: &A) -> Result<()> {
            $aw!(self.conn.core.sub_send("SSUBSCRIBE", channels, SUB_SHARDS, true))
        }

        /// `UNSUBSCRIBE channel...`; no channels is every channel.
        pub $($kw)? fn unsubscribe<A: Args + ?Sized>(&mut self, channels: &A) -> Result<()> {
            $aw!(self.conn.core.sub_send("UNSUBSCRIBE", channels, SUB_CHANNELS, false))
        }

        /// `PUNSUBSCRIBE pattern...`; no patterns is every pattern.
        pub $($kw)? fn punsubscribe<A: Args + ?Sized>(&mut self, patterns: &A) -> Result<()> {
            $aw!(self.conn.core.sub_send("PUNSUBSCRIBE", patterns, SUB_PATTERNS, false))
        }

        /// `SUNSUBSCRIBE shardchannel...`; no channels is every one.
        pub $($kw)? fn sunsubscribe<A: Args + ?Sized>(&mut self, channels: &A) -> Result<()> {
            $aw!(self.conn.core.sub_send("SUNSUBSCRIBE", channels, SUB_SHARDS, false))
        }

        /// Sends `PING`; its answer comes as a [`MessageKind::Pong`] message.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.conn.core.sub_send("PING", &(), 0, false))
        }

        /// The next message, waiting as long as the connection's I/O timeout
        /// allows (for ever without one). A timeout closes the connection.
        pub $($kw)? fn recv(&mut self) -> Result<Message<'_>> {
            match $aw!(self.conn.core.next_message(None))? {
                Some((s, e)) => Message::parse(self.conn.core.io.body(s, e)),
                None => Err(Error::Closed),
            }
        }

        /// The next message, waiting at most `timeout`; `None` if none came,
        /// which leaves the connection as it was.
        pub $($kw)? fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Message<'_>>> {
            let t = if timeout.is_zero() { Duration::from_nanos(1) } else { timeout };
            match $aw!(self.conn.core.next_message(Some(t)))? {
                Some((s, e)) => Message::parse(self.conn.core.io.body(s, e)).map(Some),
                None => Ok(None),
            }
        }
    };
}
