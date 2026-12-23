//! The public API, written once for both front ends.
//!
//! The macros take the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. `Conn` is the type of the module the macros are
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
        /// Connects with a URL, `qdrant://api-key@localhost:6334` (see
        /// [`Config`]'s `from_str`), and asks the server for its version,
        /// which checks the API key.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// Follows a collection's points by polling; see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// The server's version: `HealthCheck`.
        pub $($kw)? fn health(&mut self) -> Result<&str> {
            $aw!(self.core.health())
        }

        /// Makes any call: `method` such as `/qdrant.Points/Recommend`,
        /// `request` the encoded request message. Returns the encoded
        /// response message, borrowed until the next call.
        pub $($kw)? fn invoke(&mut self, method: &str, request: &[u8]) -> Result<&[u8]> {
            $aw!(self.core.invoke(method, request))
        }

        /// Makes several calls at once, each `(method, request)` as for
        /// [`invoke`](Self::invoke), all in flight together on the one
        /// connection, each on an HTTP/2 stream of its own: one write
        /// sends them (in waves of at most 128, and as many as the server
        /// allows), and their answers are read as they come. `each` is
        /// given every call's index and its response message, or its
        /// error, in order. An error returned is the connection's: the
        /// calls not yet given to `each` may or may not have been made.
        pub $($kw)? fn invoke_many(
            &mut self,
            calls: &[(&str, &[u8])],
            mut each: impl FnMut(usize, Result<&[u8]>),
        ) -> Result<()> {
            $aw!(self.core.invoke_many(calls, &mut each))
        }

        /// Creates a collection.
        pub $($kw)? fn create_collection(&mut self, config: &CollectionConfig<'_>) -> Result<()> {
            $aw!(self.core.create_collection(config))
        }

        /// Deletes a collection. A missing one is not an error.
        pub $($kw)? fn delete_collection(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.delete_collection(name))
        }

        /// Whether a collection exists.
        pub $($kw)? fn collection_exists(&mut self, name: &str) -> Result<bool> {
            $aw!(self.core.collection_exists(name))
        }

        /// The collections' names.
        pub $($kw)? fn collections(&mut self) -> Result<Names<'_>> {
            $aw!(self.core.collections())
        }

        /// What Qdrant says of a collection; a missing one is
        /// [`Error::is_not_found`](crate::Error::is_not_found).
        pub $($kw)? fn collection(&mut self, name: &str) -> Result<CollectionInfo> {
            $aw!(self.core.collection(name))
        }

        /// Indexes a payload field, which filtering on it needs for speed
        /// and, for full-text matching, at all. Waits for the index.
        pub $($kw)? fn create_field_index(&mut self, collection: &str, field: &str, kind: FieldType) -> Result<()> {
            $aw!(self.core.create_field_index(collection, field, kind))
        }

        /// Writes points, replacing those with the same ids. With `wait`,
        /// returns once they are written and searchable; without, once they
        /// are accepted.
        pub $($kw)? fn upsert(&mut self, collection: &str, points: &[Point<'_>], wait: bool) -> Result<Update> {
            $aw!(self.core.upsert(collection, points, wait))
        }

        /// [`upsert`](Self::upsert)s each of `batches` in a call of its own,
        /// all in flight at once on the one connection, as
        /// [`invoke_many`](Self::invoke_many) makes them: the server writes
        /// them in parallel. `each` is given every batch's index and its
        /// outcome, in order.
        pub $($kw)? fn upsert_many(
            &mut self,
            collection: &str,
            batches: &[&[Point<'_>]],
            wait: bool,
            mut each: impl FnMut(usize, Result<Update>),
        ) -> Result<()> {
            $aw!(self.core.upsert_many(collection, batches, wait, &mut each))
        }

        /// [`upsert`](Self::upsert)s the points of a [`Batch`], and empties
        /// it.
        pub $($kw)? fn upsert_batch(&mut self, collection: &str, batch: &mut Batch, wait: bool) -> Result<Update> {
            $aw!(self.core.upsert_batch(collection, batch, wait))
        }

        /// Reads the points with `ids`, those that exist, with their
        /// payloads and, if `with_vectors`, their vectors.
        pub $($kw)? fn get(&mut self, collection: &str, ids: &[PointId<'_>], with_vectors: bool) -> Result<Points<'_>> {
            $aw!(self.core.get(collection, ids, with_vectors))
        }

        /// Deletes the points with `ids`.
        pub $($kw)? fn delete(&mut self, collection: &str, ids: &[PointId<'_>], wait: bool) -> Result<Update> {
            $aw!(self.core.delete(collection, ids, wait))
        }

        /// Deletes the points `filter` selects.
        pub $($kw)? fn delete_where(&mut self, collection: &str, filter: &Filter<'_>, wait: bool) -> Result<Update> {
            $aw!(self.core.delete_where(collection, filter, wait))
        }

        /// Merges `payload` into the payloads of the points with `ids`.
        pub $($kw)? fn set_payload(
            &mut self,
            collection: &str,
            ids: &[PointId<'_>],
            payload: &[(&str, Value<'_>)],
            wait: bool,
        ) -> Result<Update> {
            $aw!(self.core.set_payload(collection, ids, payload, wait))
        }

        /// Merges the members of `json`, the text of a JSON object, into
        /// the payloads of the points with `ids`: written straight into the
        /// request, with nothing built between.
        pub $($kw)? fn set_payload_json(
            &mut self,
            collection: &str,
            ids: &[PointId<'_>],
            json: &str,
            wait: bool,
        ) -> Result<Update> {
            $aw!(self.core.set_payload_json(collection, ids, json, wait))
        }

        /// Finds the points nearest a vector, nearest first, each with its
        /// score.
        pub $($kw)? fn search(&mut self, collection: &str, search: &Search<'_>) -> Result<Points<'_>> {
            $aw!(self.core.search(collection, search))
        }

        /// Runs a universal query: nearest by a vector, an id, sparse or
        /// multi-vectors, recommend, discover, context, order by a payload
        /// key, fusion of prefetches (hybrid search) or a random sample.
        pub $($kw)? fn query(&mut self, collection: &str, query: &Query<'_>) -> Result<Points<'_>> {
            $aw!(self.core.query(collection, query))
        }

        /// Runs several queries in one request; [`Batches::next`] gives each
        /// query's points in order.
        pub $($kw)? fn query_batch(&mut self, collection: &str, queries: &[Query<'_>]) -> Result<Batches<'_>> {
            $aw!(self.core.query_batch(collection, queries))
        }

        /// Runs a query and groups its hits by the payload key `group_by`,
        /// at most `group_size` hits a group and `query.limit` groups.
        pub $($kw)? fn query_groups(
            &mut self,
            collection: &str,
            query: &Query<'_>,
            group_by: &str,
            group_size: u64,
        ) -> Result<Groups<'_>> {
            $aw!(self.core.query_groups(collection, query, group_by, group_size))
        }

        /// Creates, renames and deletes aliases in one atomic change.
        pub $($kw)? fn update_aliases(&mut self, changes: &[AliasChange<'_>]) -> Result<()> {
            $aw!(self.core.update_aliases(changes))
        }

        /// Points the alias `alias` at `collection`.
        pub $($kw)? fn create_alias(&mut self, alias: &str, collection: &str) -> Result<()> {
            $aw!(self.core.update_aliases(&[AliasChange::Create { collection, alias }]))
        }

        /// Renames the alias `old` to `new`.
        pub $($kw)? fn rename_alias(&mut self, old: &str, new: &str) -> Result<()> {
            $aw!(self.core.update_aliases(&[AliasChange::Rename { from: old, to: new }]))
        }

        /// Deletes the alias `alias`.
        pub $($kw)? fn delete_alias(&mut self, alias: &str) -> Result<()> {
            $aw!(self.core.update_aliases(&[AliasChange::Delete(alias)]))
        }

        /// Lists every alias as `(alias, collection)`.
        pub $($kw)? fn aliases(&mut self) -> Result<Aliases<'_>> {
            $aw!(self.core.aliases(None))
        }

        /// Lists the aliases of one collection as `(alias, collection)`.
        pub $($kw)? fn collection_aliases(&mut self, collection: &str) -> Result<Aliases<'_>> {
            $aw!(self.core.aliases(Some(collection)))
        }

        /// Reads a page of the points `filter` selects (all, for `None`), in
        /// id order from `offset` (the start, for `None`), with their
        /// payloads; [`Points::next_offset`] is the next page's offset.
        pub $($kw)? fn scroll(
            &mut self,
            collection: &str,
            filter: Option<&Filter<'_>>,
            offset: Option<PointId<'_>>,
            limit: u32,
            with_vectors: bool,
        ) -> Result<Points<'_>> {
            $aw!(self.core.scroll(collection, filter, offset, limit, with_vectors))
        }

        /// Counts the points `filter` selects (all, for `None`). Without
        /// `exact`, the count may be an estimate.
        pub $($kw)? fn count(&mut self, collection: &str, filter: Option<&Filter<'_>>, exact: bool) -> Result<u64> {
            $aw!(self.core.count(collection, filter, exact))
        }

        /// Makes the point calls that follow (upserts, deletes, reads,
        /// searches, queries, scrolls and counts) go to the shards of `keys`,
        /// in a collection with custom sharding; with `fallback`, a write
        /// to a key that has no shards yet goes to that key's instead. An
        /// empty `keys` with no fallback goes back to every shard.
        pub fn set_shard_keys(&mut self, keys: &[ShardKey<'_>], fallback: Option<ShardKey<'_>>) -> Result<()> {
            self.core.set_shard_keys(keys, fallback)
        }

        /// Creates the shards of `key` in a collection with custom
        /// sharding.
        pub $($kw)? fn create_shard_key(
            &mut self,
            collection: &str,
            key: ShardKey<'_>,
            options: &ShardKeyOptions<'_>,
        ) -> Result<bool> {
            $aw!(self.core.create_shard_key(collection, key, options))
        }

        /// Deletes the shards of `key`, and the points in them.
        pub $($kw)? fn delete_shard_key(&mut self, collection: &str, key: ShardKey<'_>) -> Result<bool> {
            $aw!(self.core.delete_shard_key(collection, key))
        }

        /// The shard keys of a collection.
        pub $($kw)? fn shard_keys(&mut self, collection: &str) -> Result<ShardKeys<'_>> {
            $aw!(self.core.shard_keys(collection))
        }

        /// Makes a snapshot of a collection, on the server's disk; download
        /// it from the REST port.
        pub $($kw)? fn create_snapshot(&mut self, collection: &str) -> Result<Snapshot<'_>> {
            $aw!(self.core.create_snapshot(Some(collection)))
        }

        /// The snapshots of a collection.
        pub $($kw)? fn snapshots(&mut self, collection: &str) -> Result<Snapshots<'_>> {
            $aw!(self.core.snapshots(Some(collection)))
        }

        /// Deletes a snapshot of a collection.
        pub $($kw)? fn delete_snapshot(&mut self, collection: &str, name: &str) -> Result<()> {
            $aw!(self.core.delete_snapshot(Some(collection), name))
        }

        /// Makes a snapshot of the whole storage: every collection.
        pub $($kw)? fn create_full_snapshot(&mut self) -> Result<Snapshot<'_>> {
            $aw!(self.core.create_snapshot(None))
        }

        /// The snapshots of the whole storage.
        pub $($kw)? fn full_snapshots(&mut self) -> Result<Snapshots<'_>> {
            $aw!(self.core.snapshots(None))
        }

        /// Deletes a snapshot of the whole storage.
        pub $($kw)? fn delete_full_snapshot(&mut self, name: &str) -> Result<()> {
            $aw!(self.core.delete_snapshot(None, name))
        }

        /// Whether [`close`](Self::close) was called.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Checks, without a round trip, that the connection is still good,
        /// dropping it if not (the next call opens another); false once
        /// closed.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Closes the client.
        pub fn close(&mut self) {
            self.core.close_now()
        }
    };
}

macro_rules! poll_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next change, polling until one comes.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<crate::poll::Change<'_>> {
            // With no deadline, a poll comes back only with a change.
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, None))?.ok_or(crate::Error::Closed)
        }

        /// Waits up to about `timeout` for the next change; `None` if none
        /// came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<crate::poll::Change<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            $aw!(crate::poll::next(&mut self.conn.core, &mut self.state, Some(deadline)))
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
