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

        /// Runs a Redis Stack `FT.SEARCH` query and reads its documents,
        /// borrowed from the reply: see [`search`](crate::search).
        #[inline]
        pub $($kw)? fn search<'c>(&'c mut self, q: &crate::search::Search<'_>) -> Result<crate::search::Hits<'c>> {
            let r: Reply<'c> = $aw!(self.core.cmd(q))?;
            q.read(r)
        }

        /// Runs `FT.AGGREGATE` with these arguments (`"idx"`, `"*"`,
        /// `"GROUPBY"`, ...; the command's name is added) and reads its rows.
        #[inline]
        pub $($kw)? fn aggregate<'c, A: Args + ?Sized>(&'c mut self, args: &A) -> Result<crate::search::Hits<'c>> {
            let r: Reply<'c> = $aw!(self.core.cmd(&("FT.AGGREGATE", args)))?;
            crate::search::Hits::rows(r)
        }

        /// Turns client-side caching on: the server tracks the keys this
        /// connection reads (`CLIENT TRACKING ON`) and tells it when one
        /// changes, and [`cached`](Self::cached) answers from up to
        /// `entries` replies kept here, none over 1 MiB. RESP3 only.
        ///
        /// The server's invalidations come on this connection: a cached
        /// command first reads those that have arrived, without waiting, so
        /// a reply is never served after the connection was told its key
        /// changed.
        pub $($kw)? fn enable_cache(&mut self, entries: usize) -> Result<()> {
            $aw!(self.core.enable_cache(entries, 1 << 20))
        }

        /// Turns client-side caching off and drops what it held.
        pub $($kw)? fn disable_cache(&mut self) -> Result<()> {
            $aw!(self.core.disable_cache())
        }

        /// Runs a read-only command on one key (`GET`, `HGETALL`,
        /// `LRANGE`, `SMEMBERS`, ...) through the cache: from memory when
        /// it holds the reply, else from the server, the reply then kept.
        /// A hit costs no round trip and allocates nothing.
        #[inline]
        pub $($kw)? fn cached<'c, T: FromReply<'c>, A: Args + ?Sized>(&'c mut self, args: &A) -> Result<T> {
            let body = $aw!(self.core.cached(args))?;
            T::from_reply(Reply::new(body))
        }

        /// How the cache has done; `None` with caching off.
        pub fn cache_stats(&self) -> Option<crate::CacheStats> {
            self.core.cache.as_ref().map(|c| c.stats)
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

        /// Whether the connection was closed, by [`Conn::close`], after an
        /// error that left it unusable, or by a command dropped part way.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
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

macro_rules! cluster_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects to a cluster through any of its nodes, given as
        /// `redis://node1:7000,node2:7000`, and learns which node serves
        /// which slot.
        pub $($kw)? fn connect(url: &str) -> Result<Cluster> {
            let config: Config = url.parse()?;
            Ok(Cluster { core: $aw!(ClusterCore::connect(&config))? })
        }

        /// Connects with a [`Config`], whose [`hosts`](Config::hosts) are
        /// the nodes to start from.
        pub $($kw)? fn connect_config(config: &Config) -> Result<Cluster> {
            Ok(Cluster { core: $aw!(ClusterCore::connect(config))? })
        }

        /// Runs a command on the master of its key's slot, following
        /// `MOVED` and `ASK` and waiting out `TRYAGAIN` and `CLUSTERDOWN`,
        /// and converts the reply as [`Conn::cmd`] does. A command with no
        /// key goes to any master. The keys of a command with several must
        /// share a slot: give them a hash tag, `{user1}.name` and
        /// `{user1}.mail`.
        ///
        /// A command is sent again only when nothing reached the server or
        /// the server redirected it: one whose connection failed after it
        /// went out returns the error, since it may have run.
        #[inline]
        pub $($kw)? fn cmd<'c, T: FromReply<'c>, A: Args + ?Sized>(&'c mut self, args: &A) -> Result<T> {
            let (node, s, e) = $aw!(self.core.run(args))?;
            T::from_reply(self.core.reply(node, s, e))
        }

        /// `GET key`: `None` if there is no such key.
        #[inline]
        pub $($kw)? fn get<'c, T: FromReply<'c>, K: ToArg>(&'c mut self, key: K) -> Result<Option<T>> {
            let (node, s, e) = $aw!(self.core.run(&("GET", ArgRef(&key))))?;
            Option::<T>::from_reply(self.core.reply(node, s, e))
        }

        /// `SET key value`.
        #[inline]
        pub $($kw)? fn set<K: ToArg, V: ToArg>(&mut self, key: K, value: V) -> Result<()> {
            $aw!(self.core.run(&("SET", ArgRef(&key), ArgRef(&value)))).map(|_| ())
        }

        /// The connection to the master of `key`'s slot, for what needs one
        /// connection: a pipeline or a transaction over keys of one slot,
        /// a shard channel's subscriber. A redirection there is returned as
        /// the error it is.
        pub $($kw)? fn conn_for_key(&mut self, key: impl AsRef<[u8]>) -> Result<&mut Conn> {
            let node = $aw!(self.core.node_of_key(key.as_ref()))?;
            $aw!(self.core.conn(node))
        }

        /// The connection to the node at `host:port`, as the map names it
        /// (see [`masters`](Self::masters)), to run a command on each:
        /// `SCAN`, `FLUSHALL`, `INFO`.
        pub $($kw)? fn conn_to(&mut self, host: &str, port: u16) -> Result<&mut Conn> {
            let node = match self.core.nodes.iter().position(|n| n.host == host && n.port == port) {
                Some(n) => n,
                None => return Err(Error::Usage("no such node in the cluster")),
            };
            $aw!(self.core.conn(node))
        }

        /// The masters, as `host:port`, from the last map.
        pub fn masters(&self) -> Vec<(String, u16)> {
            self.core.masters()
        }

        /// Starts a pipeline over the cluster's keys, whatever their
        /// slots: the commands are split by node, each node's sent in one
        /// write, every write made before any reply is read, and the
        /// replies read back in the order the commands were queued. A
        /// command redirected (a slot being moved) is run again alone. The
        /// commands of one node run in order; those of different nodes, at
        /// once. Once warm, a pipeline allocates nothing.
        pub fn pipeline(&mut self) -> ClusterPipeline<'_> {
            self.core.batch_start();
            ClusterPipeline { cluster: self, err: None }
        }

        /// The slot of a key: what [`cmd`](Self::cmd) routes by.
        pub fn slot(key: impl AsRef<[u8]>) -> u16 {
            crate::cluster::slot_of(key.as_ref())
        }

        /// Asks for the slot map now, as a redirection makes the next
        /// command do.
        pub $($kw)? fn refresh(&mut self) -> Result<()> {
            $aw!(self.core.refresh())
        }

        /// Closes every connection.
        pub fn close(mut self) {
            self.core.close();
        }
    };
}

/// A call of the front end's own method: as it is on the blocking API.
macro_rules! now {
    ($e:expr) => {
        $e
    };
}

/// An entry stream's methods.
macro_rules! entry_api {
    ($($kw:ident)?; $aw:ident; $own:ident) => {
        pub(crate) $($kw)? fn open(mut conn: Conn, opts: &EntryOptions) -> Result<Self> {
            opts.check()?;
            let mut state = EntryState::new(opts, conn.core.db);
            if let Some((group, _)) = &opts.group {
                if opts.create_group {
                    let from = if opts.start == Start::Beginning { "0" } else { "$" };
                    for s in &opts.streams {
                        match $aw!(conn.core.cmd::<(), _>(&("XGROUP", "CREATE", s.as_str(), group.as_str(), from, "MKSTREAM"))) {
                            Ok(()) => {}
                            Err(Error::Server(e)) if e.kind == "BUSYGROUP" => {}
                            Err(e) => return Err(e),
                        }
                    }
                }
            } else if opts.start == Start::Now {
                // The ID of each stream's last entry now, so that reading
                // again after an empty read does not pass over what came
                // between.
                for (s, last) in opts.streams.iter().zip(state.last.iter_mut()) {
                    let r: Reply<'_> = $aw!(conn.core.cmd(&("XREVRANGE", s.as_str(), "+", "-", "COUNT", 1u32)))?;
                    let id = r.get(0).and_then(|e| e.get(0)).and_then(|id| id.as_bytes()).and_then(EntryId::parse);
                    *last = id.unwrap_or_default();
                }
            }
            Ok(EntryStream { conn, state, block: opts.block })
        }

        /// The next entry or end of a read, waiting on the server while
        /// there is none. The event borrows the stream until the next call.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Event<'_>> {
            while !$own!(self.fill(None))? {}
            let (s, e) = self.state.reply;
            self.state.pop(self.conn.core.io.body(s, e)).ok_or(Error::Protocol("a stream entry went missing"))
        }

        /// Waits up to about `timeout` for the next event; `None` if none
        /// came.
        pub $($kw)? fn next_timeout(&mut self, timeout: Duration) -> Result<Option<Event<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            if !$own!(self.fill(Some(deadline)))? {
                return Ok(None);
            }
            let (s, e) = self.state.reply;
            Ok(self.state.pop(self.conn.core.io.body(s, e)))
        }

        $($kw)? fn fill(&mut self, deadline: Option<std::time::Instant>) -> Result<bool> {
            loop {
                if self.state.has_ready() {
                    return Ok(true);
                }
                let block = match deadline {
                    None => self.block,
                    Some(d) => {
                        let now = std::time::Instant::now();
                        if now >= d && !self.state.in_history() {
                            return Ok(false);
                        }
                        d.saturating_duration_since(now).min(self.block)
                    }
                };
                let ms = (block.as_millis() as u64).max(1);
                $aw!(self.conn.core.entry_read(&mut self.state, Some(ms)))?;
                if deadline.is_some_and(|d| std::time::Instant::now() >= d) && !self.state.has_ready() {
                    return Ok(false);
                }
            }
        }

        /// Acknowledges, in a consumer group, every entry handed on so far:
        /// `XACK` goes out with the next read, or with
        /// [`close`](Self::close). Without a group it does nothing.
        pub fn ack(&mut self) {
            self.state.ack();
        }

        /// Sends the acknowledgements owed, then closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            if self.state.acks_owed() {
                $aw!(self.conn.core.entry_read(&mut self.state, Some(1)))?;
            }
            $own!(self.conn.close())
        }

        /// Whether the connection is closed.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }
    };
}

/// A keyspace stream's methods.
macro_rules! keyspace_api {
    ($($kw:ident)?; $aw:ident; $own:ident) => {
        pub(crate) $($kw)? fn open(mut conn: Conn, opts: &KeyspaceOptions) -> Result<Self> {
            match &opts.configure {
                Some(flags) => {
                    $aw!(conn.core.cmd::<(), _>(&("CONFIG", "SET", "notify-keyspace-events", flags.as_str())))?;
                }
                None => {
                    // Where CONFIG is allowed, say plainly that nothing
                    // would come; where it is not, trust the server's setup.
                    let r: Result<Reply<'_>> = $aw!(conn.core.cmd(&("CONFIG", "GET", "notify-keyspace-events")));
                    if let Ok(r) = r {
                        let flags = r.field("notify-keyspace-events").and_then(|f| f.as_bytes());
                        if flags.is_some_and(|f| !f.contains(&b'K')) {
                            return Err(Error::Usage(
                                "keyspace notifications are off: set notify-keyspace-events with K (KeyspaceOptions::configure)",
                            ));
                        }
                    }
                }
            }
            let prefix = format!("__keyspace@{}__:", conn.core.db);
            let channel = format!("{prefix}{}", opts.pattern);
            $aw!(conn.core.sub_send("PSUBSCRIBE", &(channel.as_str(),), SUB_PATTERNS, true))?;
            let db = conn.core.db.to_string();
            let mut s = KeyspaceStream { conn, prefix, db, last: (0, 0), pinged: false };
            // The subscription's confirmation, within the I/O timeout.
            loop {
                let Some((a, b)) = $aw!(s.conn.core.next_message(None))? else { return Err(Error::Closed) };
                if Message::parse(s.conn.core.io.body(a, b))?.kind == MessageKind::Subscribe {
                    break;
                }
            }
            Ok(s)
        }

        /// The next change to a key, waiting for it. A server silent for
        /// 30 seconds is sent a `PING`; one that does not answer within as
        /// long again ends the stream with [`Error::Closed`].
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<KeyChange<'_>> {
            loop {
                if $own!(self.wait(Duration::from_secs(30)))? {
                    break;
                }
                if self.pinged {
                    // Asked, and no answer in time: the server is gone.
                    self.conn.core.broken = true;
                    return Err(Error::Closed);
                }
                $aw!(self.conn.core.sub_send("PING", &(), 0, false))?;
                self.pinged = true;
            }
            self.current().ok_or(Error::Protocol("a keyspace event went missing"))
        }

        /// Waits up to `timeout` for the next change to a key; `None` if
        /// none came.
        pub $($kw)? fn next_timeout(&mut self, timeout: Duration) -> Result<Option<KeyChange<'_>>> {
            if !$own!(self.wait(timeout))? {
                return Ok(None);
            }
            Ok(self.current())
        }

        /// Reads messages until a keyspace event, for up to `timeout`.
        $($kw)? fn wait(&mut self, timeout: Duration) -> Result<bool> {
            let deadline = std::time::Instant::now() + timeout;
            loop {
                let left = deadline.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    return Ok(false);
                }
                let Some(span) = $aw!(self.conn.core.next_message(Some(left)))? else { return Ok(false) };
                self.last = span;
                let m = Message::parse(self.conn.core.io.body(span.0, span.1))?;
                match m.kind {
                    MessageKind::PMessage if m.channel.starts_with(self.prefix.as_bytes()) => return Ok(true),
                    MessageKind::Pong => self.pinged = false,
                    _ => {}
                }
            }
        }

        /// The event of the last message read.
        fn current(&self) -> Option<KeyChange<'_>> {
            let (a, b) = self.last;
            let m = Message::parse(self.conn.core.io.body(a, b)).ok()?;
            let key = m.channel.get(self.prefix.len()..)?;
            let event = std::str::from_utf8(m.payload).ok()?;
            Some(KeyChange::new(key, event, &self.db))
        }

        /// Whether the connection is closed.
        pub fn is_closed(&self) -> bool {
            self.conn.is_closed()
        }
    };
}

macro_rules! cluster_pipeline_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Queues a command, its arguments copied. Nothing is sent until
        /// [`send`](Self::send).
        #[inline]
        pub fn cmd<A: Args + ?Sized>(&mut self, args: &A) -> &mut Self {
            if self.err.is_none() {
                if let Err(e) = self.cluster.core.batch_push(args) {
                    self.err = Some(e);
                }
            }
            self
        }

        /// How many commands are queued.
        pub fn len(&self) -> usize {
            self.cluster.core.batch_queued()
        }

        /// Whether no command is queued.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Sends the commands and reads every reply. A node that fails
        /// fails its own commands only: their replies are the error.
        pub $($kw)? fn send(self) -> Result<ClusterReplies<'c>> {
            if let Some(e) = self.err {
                return Err(e);
            }
            $aw!(self.cluster.core.batch_send())?;
            Ok(ClusterReplies { cluster: self.cluster, next: 0 })
        }
    };
}

macro_rules! cluster_replies_api {
    () => {
        /// The next command's reply, converted; an error reply, or the
        /// error of a node that failed, is returned as the error and leaves
        /// the rest to read.
        #[inline]
        pub fn next<'r, T: FromReply<'r>>(&'r mut self) -> Result<T> {
            let i = self.next;
            self.next += 1;
            T::from_reply(self.cluster.core.batch_reply(i)?)
        }

        /// How many replies are left.
        pub fn remaining(&self) -> usize {
            self.cluster.core.batch_len().saturating_sub(self.next)
        }

        /// The first error among the replies left, if any.
        pub fn finish(mut self) -> Result<()> {
            let mut first = Ok(());
            while self.remaining() > 0 {
                if let Err(e) = self.next::<crate::resp::Reply<'_>>() {
                    if first.is_ok() {
                        first = Err(e);
                    }
                }
            }
            first
        }
    };
}
