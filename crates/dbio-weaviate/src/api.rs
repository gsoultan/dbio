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

        /// Follows a class's objects by polling; see [`poll`](crate::poll).
        pub $($kw)? fn poll_stream(mut self, opts: &crate::poll::PollOptions) -> Result<PollStream> {
            let mut state = crate::poll::PollState::new(opts)?;
            $aw!(crate::poll::open(&mut self.core, &mut state, opts.starts_now()))?;
            Ok(PollStream { conn: self, state })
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

        /// Aggregates a class: the object count and the properties' metrics,
        /// of all objects or of each group.
        pub $($kw)? fn aggregate(&mut self, aggregate: &Aggregate<'_>) -> Result<Groups<'_>> {
            $aw!(self.core.aggregate(aggregate))
        }

        /// Adds a reference from `reference.class`/`id`'s property to
        /// `to_class`/`to_id`.
        pub $($kw)? fn add_reference(&mut self, reference: &Reference<'_>) -> Result<()> {
            $aw!(self.core.reference("POST", reference))
        }

        /// Removes a reference.
        pub $($kw)? fn delete_reference(&mut self, reference: &Reference<'_>) -> Result<()> {
            $aw!(self.core.reference("DELETE", reference))
        }

        /// Sets a reference property to refer to `to`, `(class, id)` pairs,
        /// alone; `from.to_class` and `from.to_id` are not used.
        pub $($kw)? fn replace_references(&mut self, from: &Reference<'_>, to: &[(&str, &str)]) -> Result<()> {
            $aw!(self.core.replace_references(from, to))
        }

        /// Adds many references in one request; returns how many failed.
        pub $($kw)? fn batch_references(&mut self, references: &[Reference<'_>]) -> Result<usize> {
            $aw!(self.core.batch_references(references))
        }

        /// Starts a backup `id` to `backend` (such as `filesystem` or `s3`)
        /// of the classes in `include`, or of all but those in `exclude`.
        pub $($kw)? fn create_backup(
            &mut self,
            backend: &str,
            id: &str,
            include: &[&str],
            exclude: &[&str],
        ) -> Result<BackupStatus<'_>> {
            $aw!(self.core.start_backup(backend, id, include, exclude, false))
        }

        /// A backup's state.
        pub $($kw)? fn backup_status(&mut self, backend: &str, id: &str) -> Result<BackupStatus<'_>> {
            $aw!(self.core.backup_state(backend, id, false))
        }

        /// Cancels a running backup.
        pub $($kw)? fn cancel_backup(&mut self, backend: &str, id: &str) -> Result<()> {
            $aw!(self.core.cancel_backup(backend, id))
        }

        /// Starts restoring backup `id` from `backend`: the classes in
        /// `include`, or all but those in `exclude`. They must not exist.
        pub $($kw)? fn restore_backup(
            &mut self,
            backend: &str,
            id: &str,
            include: &[&str],
            exclude: &[&str],
        ) -> Result<BackupStatus<'_>> {
            $aw!(self.core.start_backup(backend, id, include, exclude, true))
        }

        /// A restore's state.
        pub $($kw)? fn restore_status(&mut self, backend: &str, id: &str) -> Result<BackupStatus<'_>> {
            $aw!(self.core.backup_state(backend, id, true))
        }

        /// Waits for a backup (or, with `restore`, a restore) to end, for
        /// `timeout` at most; returns its last state.
        pub $($kw)? fn wait_backup(
            &mut self,
            backend: &str,
            id: &str,
            restore: bool,
            timeout: std::time::Duration,
        ) -> Result<BackupStatus<'_>> {
            $aw!(self.core.wait_backup(backend, id, restore, timeout))
        }

        /// Creates a role with permissions, a JSON array such as
        /// `[{"action":"read_data","data":{"collection":"Book"}}]`.
        pub $($kw)? fn create_role(&mut self, role: &str, permissions: &str) -> Result<()> {
            $aw!(self.core.create_role(role, permissions))
        }

        /// Deletes a role.
        pub $($kw)? fn delete_role(&mut self, role: &str) -> Result<()> {
            $aw!(self.core.delete_role(role))
        }

        /// The roles as JSON, with their permissions.
        pub $($kw)? fn roles(&mut self) -> Result<&str> {
            $aw!(async { Ok(self.core.roles("").await?.unwrap_or("[]")) })
        }

        /// A role as JSON, `None` if there is none of that name.
        pub $($kw)? fn role(&mut self, role: &str) -> Result<Option<&str>> {
            if role.is_empty() {
                return Err(crate::Error::Usage("a role name is needed"));
            }
            $aw!(self.core.roles(role))
        }

        /// Adds permissions (a JSON array) to a role.
        pub $($kw)? fn add_permissions(&mut self, role: &str, permissions: &str) -> Result<()> {
            $aw!(self.core.role_permissions(role, permissions, true))
        }

        /// Removes permissions (a JSON array) from a role.
        pub $($kw)? fn remove_permissions(&mut self, role: &str, permissions: &str) -> Result<()> {
            $aw!(self.core.role_permissions(role, permissions, false))
        }

        /// Gives a database user roles.
        pub $($kw)? fn assign_roles(&mut self, user: &str, roles: &[&str]) -> Result<()> {
            $aw!(self.core.user_roles_change(user, roles, true))
        }

        /// Takes roles from a database user.
        pub $($kw)? fn revoke_roles(&mut self, user: &str, roles: &[&str]) -> Result<()> {
            $aw!(self.core.user_roles_change(user, roles, false))
        }

        /// A database user's roles, as JSON.
        pub $($kw)? fn user_roles(&mut self, user: &str) -> Result<&str> {
            $aw!(self.core.user_roles(user))
        }

        /// Creates a database user; returns its API key, shown only now.
        pub $($kw)? fn create_user(&mut self, user: &str) -> Result<&str> {
            $aw!(self.core.create_user(user))
        }

        /// Gives a database user a new API key, and returns it.
        pub $($kw)? fn rotate_user_key(&mut self, user: &str) -> Result<&str> {
            $aw!(self.core.rotate_user_key(user))
        }

        /// Activates or deactivates a database user.
        pub $($kw)? fn set_user_active(&mut self, user: &str, active: bool) -> Result<()> {
            $aw!(self.core.user_active(user, active))
        }

        /// Deletes a database user.
        pub $($kw)? fn delete_user(&mut self, user: &str) -> Result<()> {
            $aw!(self.core.delete_user(user))
        }

        /// The database users, as JSON.
        pub $($kw)? fn users(&mut self) -> Result<&str> {
            $aw!(self.core.users())
        }

        /// The calling user's name, roles and groups, as JSON.
        pub $($kw)? fn own_info(&mut self) -> Result<&str> {
            $aw!(self.core.own_info())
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

macro_rules! grpc_api {
    ($($kw:ident)?; $aw:ident) => {
        /// Connects to the gRPC API with a URL, `weaviate://api-key@host:8080`
        /// (see [`Config`]'s `from_str`; the gRPC port is its `grpc_port`,
        /// 50051 by default).
        pub $($kw)? fn connect(params: &str) -> Result<GrpcConn> {
            let config: Config = params.parse()?;
            Ok(GrpcConn { core: $aw!(GrpcCore::connect_config(&config))? })
        }

        /// Connects to the gRPC API with a [`Config`].
        pub $($kw)? fn connect_config(config: &Config) -> Result<GrpcConn> {
            Ok(GrpcConn { core: $aw!(GrpcCore::connect_config(config))? })
        }

        /// Searches a collection; the hits borrow the client until its next
        /// call.
        pub $($kw)? fn search(&mut self, search: &GrpcSearch<'_>) -> Result<GrpcHits<'_>> {
            $aw!(self.core.search(search))
        }

        /// Sends a batch of objects, created or replaced, and empties it.
        /// The answer names the objects that failed.
        pub $($kw)? fn batch(&mut self, batch: &mut GrpcBatch) -> Result<GrpcBatchReply<'_>> {
            $aw!(self.core.batch(batch))
        }

        /// Deletes every object a filter matches.
        pub $($kw)? fn delete_many(&mut self, delete: &DeleteMany<'_>) -> Result<Deleted> {
            $aw!(self.core.delete_many(delete))
        }

        /// Aggregates a collection: the object count and the metrics of
        /// properties, of all objects or of each group (Weaviate 1.29 and
        /// newer). The groups borrow the client until its next call.
        pub $($kw)? fn aggregate(&mut self, aggregate: &GrpcAggregate<'_>) -> Result<GrpcGroups<'_>> {
            $aw!(self.core.aggregate(aggregate))
        }

        /// Adds references between objects, in one call (Weaviate 1.33 and
        /// newer). The answer names the references that failed, by their
        /// place in `refs`.
        pub $($kw)? fn batch_references(&mut self, refs: &[GrpcReference<'_>]) -> Result<GrpcBatchReply<'_>> {
            $aw!(self.core.batch_references(refs))
        }

        /// A collection's tenants.
        pub $($kw)? fn tenants(&mut self, collection: &str) -> Result<GrpcTenants<'_>> {
            $aw!(self.core.tenants(collection))
        }

        /// Whether the client is closed.
        pub fn is_closed(&self) -> bool {
            self.core.is_closed()
        }

        /// Looks at the socket, with no round trip, for a server that hung
        /// up, and lets the connection go if it did. Returns whether the
        /// client is open.
        pub fn check_conn(&mut self) -> bool {
            self.core.check_conn()
        }

        /// Closes the connection.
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
