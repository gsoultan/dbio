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
        /// Connects with a URL, `weaviate://api-key@localhost:8080` (see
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

        /// The server's version, host name and modules.
        pub $($kw)? fn meta(&mut self) -> Result<Meta<'_>> {
            $aw!(self.core.meta())
        }

        /// Whether the server is ready to serve: `GET /v1/.well-known/ready`.
        pub $($kw)? fn ping(&mut self) -> Result<()> {
            $aw!(self.core.ping())
        }

        /// Sends any request and returns the answer's JSON, borrowed until
        /// the next request. `path` is sent as it is, so it must be escaped,
        /// such as `/v1/nodes`; `body` is JSON, or empty for none. A status
        /// other than 2xx is an error.
        pub $($kw)? fn request(&mut self, method: &str, path: &str, body: &str) -> Result<&str> {
            $aw!(self.core.request(method, path, body))
        }

        /// Creates a class from its schema, a JSON object such as
        /// `{"class":"Book","vectorizer":"none","properties":[...]}`.
        pub $($kw)? fn create_class(&mut self, class: &str) -> Result<()> {
            $aw!(self.core.create_class(class))
        }

        /// A class's schema, as JSON borrowed until the next request, or
        /// `None` if there is no such class.
        pub $($kw)? fn class(&mut self, class: &str) -> Result<Option<&str>> {
            $aw!(self.core.class(class))
        }

        /// Whether a class exists.
        pub $($kw)? fn class_exists(&mut self, class: &str) -> Result<bool> {
            $aw!(self.core.class(class)).map(|c| c.is_some())
        }

        /// Every class's schema: `{"classes":[...]}`, as JSON.
        pub $($kw)? fn classes(&mut self) -> Result<&str> {
            $aw!(self.core.classes())
        }

        /// Deletes a class and its objects.
        pub $($kw)? fn delete_class(&mut self, class: &str) -> Result<()> {
            $aw!(self.core.delete_class(class))
        }

        /// Adds a property, a JSON object such as
        /// `{"name":"year","dataType":["int"]}`, to a class.
        pub $($kw)? fn add_property(&mut self, class: &str, property: &str) -> Result<()> {
            $aw!(self.core.add_property(class, property))
        }

        /// Adds tenants to a class with multi-tenancy.
        pub $($kw)? fn add_tenants(&mut self, class: &str, tenants: &[&str]) -> Result<()> {
            $aw!(self.core.add_tenants(class, tenants))
        }

        /// A class's tenants and their status, as JSON.
        pub $($kw)? fn tenants(&mut self, class: &str) -> Result<&str> {
            $aw!(self.core.tenants(class))
        }

        /// Deletes tenants and their objects.
        pub $($kw)? fn delete_tenants(&mut self, class: &str, tenants: &[&str]) -> Result<()> {
            $aw!(self.core.delete_tenants(class, tenants))
        }

        /// Stores a new object and returns it as stored, with its id.
        pub $($kw)? fn create(&mut self, obj: &Object<'_>) -> Result<Stored<'_>> {
            $aw!(self.core.create(obj))
        }

        /// An object, with its vectors if `with_vector`, or `None` if there
        /// is no such object. `tenant` is empty for none.
        pub $($kw)? fn get(&mut self, class: &str, id: &str, tenant: &str, with_vector: bool) -> Result<Option<Stored<'_>>> {
            $aw!(self.core.get(class, id, tenant, with_vector))
        }

        /// Whether an object exists, by `HEAD`.
        pub $($kw)? fn exists(&mut self, class: &str, id: &str, tenant: &str) -> Result<bool> {
            $aw!(self.core.exists(class, id, tenant))
        }

        /// Replaces an object's properties and vectors; `obj.id` names it.
        pub $($kw)? fn replace(&mut self, obj: &Object<'_>) -> Result<()> {
            $aw!(self.core.replace(obj))
        }

        /// Updates the properties `obj` has, keeping the others.
        pub $($kw)? fn merge(&mut self, obj: &Object<'_>) -> Result<()> {
            $aw!(self.core.merge(obj))
        }

        /// Deletes an object. Weaviate answers the same for one that is not
        /// there.
        pub $($kw)? fn delete(&mut self, class: &str, id: &str, tenant: &str) -> Result<()> {
            $aw!(self.core.delete(class, id, tenant))
        }

        /// Stores the objects of `batch` in one request, and empties it,
        /// keeping its buffer. An object that fails does not fail the
        /// request: see [`BatchResult::failed`].
        pub $($kw)? fn batch_create(&mut self, batch: &mut Batch) -> Result<BatchResult<'_>> {
            $aw!(self.core.batch_create(batch))
        }

        /// Deletes the objects of a class that `filter` matches, up to the
        /// server's limit (10,000 by default); with `dry_run`, only counts
        /// them. Returns how many matched and how many failed.
        pub $($kw)? fn batch_delete(&mut self, class: &str, filter: &Where<'_>, tenant: &str, dry_run: bool) -> Result<(u64, u64)> {
            $aw!(self.core.batch_delete(class, filter, tenant, dry_run))
        }

        /// Runs a search and returns its hits, best first, read where they
        /// lie.
        pub $($kw)? fn search(&mut self, req: &GetRequest<'_>) -> Result<Hits<'_>> {
            $aw!(self.core.search(req))
        }

        /// Counts a class's objects, or those `filter` matches.
        pub $($kw)? fn count(&mut self, class: &str, filter: Option<&Where<'_>>, tenant: &str) -> Result<u64> {
            $aw!(self.core.count(class, filter, tenant))
        }

        /// Runs a GraphQL query of your own, with `variables` as a JSON
        /// object (empty for none), and returns its `data` as JSON. An
        /// answer with errors is an error ([`crate::Error::is_graphql`]).
        pub $($kw)? fn graphql(&mut self, query: &str, variables: &str) -> Result<&str> {
            $aw!(self.core.graphql(query, variables))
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

        /// Closes the connection.
        pub fn close(mut self) -> Result<()> {
            self.core.close_now();
            Ok(())
        }
    };
}
