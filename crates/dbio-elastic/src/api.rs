//! The public API, written once for both front ends.
//!
//! The macros take the keyword the methods are declared with (nothing for
//! the blocking API, `async` for kinetio's) and the macro that finishes a
//! call into the shared core: [`blocking!`] runs it to completion at once,
//! [`awaiting!`] awaits it. `Conn`, `Rows` and `Scroll` are the types of
//! the module the macros are expanded in.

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
        /// Connects with a URL, `https://elastic:secret@es1:9200,es2:9200`
        /// (see [`Config`]'s `from_str`), and asks the cluster what it is.
        pub $($kw)? fn connect(params: &str) -> Result<Conn> {
            let config: Config = params.parse()?;
            Ok(Conn { core: $aw!(Core::connect_config(&config))? })
        }

        /// Connects with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<Conn> {
            Ok(Conn { core: $aw!(Core::connect_config(config))? })
        }

        /// What the cluster is: its name, version and distribution.
        pub $($kw)? fn info(&mut self) -> Result<Info> {
            $aw!(self.core.info())
        }

        /// Follows an index's new documents by polling; see
        /// [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
        }

        /// A round trip: `HEAD /`.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Sends any request and returns the answer's JSON, borrowed until
        /// the next request. `path` is sent as it is, so it must be escaped,
        /// such as `/my-index/_settings?flat_settings=true`; `body` is JSON,
        /// or NDJSON for `_bulk` and `_msearch`, or empty for none. A status
        /// other than 2xx is an error.
        pub $($kw)? fn request(&mut self, method: &str, path: &str, body: &str) -> Result<&str> {
            $aw!(self.core.request(method, path, body))
        }

        /// Writes `doc`, JSON, as the document `id` of `index`, replacing
        /// one that is there; an empty `id` has the cluster make one up.
        pub $($kw)? fn index(&mut self, index: &str, id: &str, doc: &str, refresh: Refresh) -> Result<WriteResult<'_>> {
            $aw!(self.core.index(index, id, doc, refresh))
        }

        /// Writes `doc` as the document `id`; one that is there already is
        /// an error ([`Error::is_conflict`]).
        pub $($kw)? fn create(&mut self, index: &str, id: &str, doc: &str, refresh: Refresh) -> Result<WriteResult<'_>> {
            $aw!(self.core.create(index, id, doc, refresh))
        }

        /// The `_source` of the document `id`, borrowed until the next
        /// request, or `None` if there is no such document. A missing index
        /// is an error.
        pub $($kw)? fn get(&mut self, index: &str, id: &str) -> Result<Option<&str>> {
            $aw!(self.core.get(index, id))
        }

        /// Merges `partial`, JSON, into the document `id`; with `upsert`, it
        /// is written as the document if there is none.
        pub $($kw)? fn update(
            &mut self,
            index: &str,
            id: &str,
            partial: &str,
            upsert: bool,
            refresh: Refresh,
        ) -> Result<WriteResult<'_>> {
            $aw!(self.core.update(index, id, partial, upsert, refresh))
        }

        /// Deletes the document `id`; a missing one is an error
        /// ([`Error::is_not_found`]).
        pub $($kw)? fn delete(&mut self, index: &str, id: &str, refresh: Refresh) -> Result<WriteResult<'_>> {
            $aw!(self.core.delete(index, id, refresh))
        }

        /// Creates an index, with `body`, its settings and mappings as JSON,
        /// or empty for the defaults.
        pub $($kw)? fn create_index(&mut self, index: &str, body: &str) -> Result<()> {
            $aw!(self.core.create_index(index, body))
        }

        /// Deletes indices, named separated by commas.
        pub $($kw)? fn delete_index(&mut self, indices: &str) -> Result<()> {
            $aw!(self.core.delete_index(indices))
        }

        /// Whether an index is there.
        pub $($kw)? fn index_exists(&mut self, index: &str) -> Result<bool> {
            $aw!(self.core.index_exists(index))
        }

        /// Refreshes indices, named separated by commas, or all with `""`:
        /// what was written shows in searches.
        pub $($kw)? fn refresh(&mut self, indices: &str) -> Result<()> {
            $aw!(self.core.refresh(indices))
        }

        /// Searches `index` (several separated by commas, or `""` for all)
        /// with `body`, the query DSL as JSON. The answer borrows the
        /// response until the next request.
        pub $($kw)? fn search(&mut self, index: &str, body: &str) -> Result<SearchResult<'_>> {
            $aw!(self.core.search(index, body))
        }

        /// How many documents of `index` match `query`, the query DSL's
        /// `query` as JSON, or all with `""`.
        pub $($kw)? fn count(&mut self, index: &str, query: &str) -> Result<u64> {
            $aw!(self.core.count(index, query))
        }

        /// The `k` documents whose vector `field` is nearest `vector`, as an
        /// approximate nearest-neighbour search: Elasticsearch's `knn` on a
        /// `dense_vector`, OpenSearch's `knn` query on a `knn_vector`.
        /// `num_candidates`, Elasticsearch's, is how many each shard looks
        /// at, 0 for ten times `k` (100 at least); `filter`, if not empty, is
        /// a query the documents must also match.
        pub $($kw)? fn knn(
            &mut self,
            index: &str,
            field: &str,
            vector: &[f32],
            k: u32,
            num_candidates: u32,
            filter: &str,
        ) -> Result<SearchResult<'_>> {
            $aw!(self.core.knn(index, field, vector, k, num_candidates, filter))
        }

        /// Reads every document a search matches, a page at a time, by the
        /// scroll API: `body`'s `size` is the page's. `keep_alive` is how
        /// long the cluster keeps the scroll between pages. A scroll left
        /// before its end is cleared before the next request.
        pub $($kw)? fn scroll(&mut self, index: &str, body: &str, keep_alive: std::time::Duration) -> Result<Scroll<'_>> {
            $aw!(self.core.scroll(index, body, keep_alive))?;
            let total = self.core.search_total();
            Ok(Scroll { raw: RawScroll { core: &mut self.core, first: true, total } })
        }

        /// Reads every document a search matches, a page at a time, in a
        /// point in time opened on `index` and closed after the last page:
        /// the search sees the index as it was when opened, and pages by
        /// `search_after`, which, unlike a scroll, holds no search context
        /// between pages. `body` is the query DSL as JSON, without `pit` or
        /// `search_after`; its `size` is the page's, 1000 if it has none.
        /// Without a `sort`, the hits come in index order; a `sort` given on
        /// OpenSearch must order the hits totally, such as with `_id` last.
        /// `keep_alive` is how long the cluster keeps the point in time
        /// between pages. One left before its end is closed before the next
        /// request.
        pub $($kw)? fn pit_search(&mut self, index: &str, body: &str, keep_alive: std::time::Duration) -> Result<PitSearch<'_>> {
            $aw!(self.core.pit_search(index, body, keep_alive))?;
            let total = self.core.search_total();
            Ok(PitSearch { raw: RawPit { core: &mut self.core, first: true, total } })
        }

        /// Opens a point in time on `index`, for searches of your own with
        /// `"pit":{"id":...}`; returns its id, borrowed until the next
        /// request. Close it with [`Conn::close_pit`].
        pub $($kw)? fn open_pit(&mut self, index: &str, keep_alive: std::time::Duration) -> Result<&str> {
            $aw!(self.core.open_pit(index, keep_alive))
        }

        /// Closes the point in time `id`.
        pub $($kw)? fn close_pit(&mut self, id: &str) -> Result<()> {
            $aw!(self.core.close_pit(id))
        }

        /// Reads the documents `ids` of `index` in one request (`_mget`),
        /// in the order asked for; a document not there is not `found`.
        pub $($kw)? fn mget(&mut self, index: &str, ids: &[&str]) -> Result<MgetResult<'_>> {
            $aw!(self.core.mget(index, ids))
        }

        /// Reads documents of several indices in one request: each is
        /// `(index, id)`.
        pub $($kw)? fn mget_docs(&mut self, docs: &[(&str, &str)]) -> Result<MgetResult<'_>> {
            $aw!(self.core.mget_docs(docs))
        }

        /// Sends the searches of `searches` as one `_msearch` request, and
        /// empties it, keeping its buffer. A search that failed does not
        /// fail the request: its answer is its error.
        pub $($kw)? fn msearch(&mut self, searches: &mut MultiSearch) -> Result<MultiSearchResult<'_>> {
            $aw!(self.core.msearch(searches))
        }

        /// Asks the cluster for its nodes (`GET /_nodes/http`) and sends
        /// the next requests to those, in place of the nodes known; returns
        /// how many there are. See also [`Config::sniff_on_start`] and
        /// [`Config::sniff_interval`].
        pub $($kw)? fn sniff(&mut self) -> Result<usize> {
            $aw!(self.core.sniff())
        }

        /// Sends the writes of `bulk` as one `_bulk` request, and empties it,
        /// keeping its buffer. A write that failed does not fail the
        /// request: see [`BulkResult::errors`].
        pub $($kw)? fn bulk(&mut self, bulk: &mut Bulk, refresh: Refresh) -> Result<BulkResult<'_>> {
            $aw!(self.core.bulk(bulk, refresh))
        }

        /// Runs a SQL query, Elasticsearch SQL or OpenSearch's SQL plugin,
        /// with parameters for its `?` placeholders (`&()` for none;
        /// OpenSearch takes none), and returns its rows, read a page at a
        /// time. Rows dropped before their end close the query's cursor
        /// before the next request.
        #[inline]
        pub $($kw)? fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Rows<'_>> {
            Ok(Rows { raw: $aw!(self.core.query(sql, params))? })
        }

        /// Runs a query that must return exactly one row.
        #[inline]
        pub $($kw)? fn query_one<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<R> {
            $aw!(self.core.query_opt(sql, params))?.ok_or(Error::NoRows)
        }

        /// Runs a query that returns at most one row.
        #[inline]
        pub $($kw)? fn query_opt<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Option<R>> {
            $aw!(self.core.query_opt(sql, params))
        }

        /// Runs a query that returns exactly one row of one value.
        #[inline]
        pub $($kw)? fn query_scalar<R: for<'a> FromValue<'a>, P: Params + ?Sized>(
            &mut self,
            sql: &str,
            params: &P,
        ) -> Result<R> {
            match $aw!(self.core.query_opt::<(R,), P>(sql, params)) {
                Ok(Some((v,))) => Ok(v),
                Ok(None) => Err(Error::NoRows),
                Err(e) => Err(e),
            }
        }

        /// Calls `f` on each row, returning how many there were; the first
        /// error `f` returns ends the calls and is returned.
        pub $($kw)? fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, f: F) -> Result<u64>
        where
            F: FnMut(&Row<'_>) -> Result<()>,
        {
            $aw!(self.core.for_each(sql, params, f))
        }

        /// Collects every row.
        pub $($kw)? fn query_all<R: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<R>> {
            $aw!(self.core.query_all(sql, params))
        }

        /// Whether the client is closed, by [`Conn::close`].
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a server that hung
        /// up, and lets the connection go if it did: the next request opens
        /// another. Returns whether the client is open.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Closes a SQL cursor or a scroll left open, waiting five seconds
        /// at most, and closes the connection.
        pub $($kw)? fn close(mut self) -> Result<()> {
            $aw!(self.core.close());
            Ok(())
        }
    };
}

macro_rules! rows_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next row, or `None` after the last. It borrows the page it
        /// came in, and lives until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<Row<'_>>> {
            $aw!(self.raw.next())
        }

        /// The result's columns.
        pub fn columns(&self) -> &[Column] {
            self.raw.columns()
        }

        /// Reads to the end and returns how many rows the result had.
        pub $($kw)? fn finish(mut self) -> Result<u64> {
            $aw!(self.raw.finish())
        }
    };
}

macro_rules! scroll_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next page of hits, or `None` at the end, when the scroll is
        /// cleared on the cluster. It lives until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<SearchResult<'_>>> {
            $aw!(self.raw.next())
        }

        /// How many documents the search matched.
        pub fn total(&self) -> u64 {
            self.raw.total
        }

        /// Clears the scroll on the cluster now, before its end.
        pub $($kw)? fn close(mut self) {
            $aw!(self.raw.close())
        }
    };
}

macro_rules! pit_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next page of hits, or `None` at the end, when the point in
        /// time is closed. It lives until the next call.
        #[inline]
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Option<SearchResult<'_>>> {
            $aw!(self.raw.next())
        }

        /// How many documents the search matched.
        pub fn total(&self) -> u64 {
            self.raw.total
        }

        /// Closes the point in time now, before its end.
        pub $($kw)? fn close(mut self) {
            $aw!(self.raw.close())
        }
    };
}

macro_rules! poll_api {
    ($($kw:ident)?; $aw:ident) => {
        /// The next change, polling until one comes.
        #[allow(clippy::should_implement_trait)]
        pub $($kw)? fn next(&mut self) -> Result<Change<'_>> {
            while !$aw!(crate::poll::fill(&mut self.conn.core, &mut self.state, None))? {}
            self.state.take(&self.conn.core)
        }

        /// Waits up to about `timeout` for the next change; `None` if none
        /// came.
        pub $($kw)? fn next_timeout(&mut self, timeout: std::time::Duration) -> Result<Option<Change<'_>>> {
            let deadline = std::time::Instant::now() + timeout;
            if !$aw!(crate::poll::fill(&mut self.conn.core, &mut self.state, Some(deadline)))? {
                return Ok(None);
            }
            self.state.take(&self.conn.core).map(Some)
        }

        /// The client, to search or write between polls.
        pub fn conn(&mut self) -> &mut Conn {
            self.state.let_go();
            &mut self.conn
        }

        /// Gives the client back.
        pub fn into_conn(self) -> Conn {
            self.conn
        }
    };
}
