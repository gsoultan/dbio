//! The client core: Weaviate's REST and GraphQL API, written once over any
//! transport.
//!
//! A client keeps one kept-alive connection. Each response is read whole
//! into the connection's buffer and parsed where it lies; what the client
//! returns borrows it until the next request.

use crate::config::{Config, Tls};
use crate::error::{DbError, Error, Result, server_text};
use crate::filter::{Where, check_name, check_uuid};
use crate::http::{Head, Io, path_escape, put_usize};
use crate::json;
use crate::result::{
    Batch, BatchResult, ItemPos, Meta, Object, Stored, batch_items, count, delete_results, graphql_data, meta, raw,
    stored,
};
use crate::row::Cell;
use crate::search::{GetRequest, HitPos, Hits, hits};
use crate::value::json_string;
use dbio_core::connect::Connect;

/// The longest error body read.
const MAX_ERROR: usize = 64 << 10;

/// A client: its connection, and the results it lends.
pub(crate) struct Core<S> {
    config: Config,
    io: Option<Io<S>>,
    /// The read buffer of a connection let go, for the next.
    spare: Vec<u8>,
    /// The connection is to be closed before the next request: the server
    /// said so.
    reopen: bool,
    closed: bool,
    /// The headers every request has, written once.
    headers: Vec<u8>,
    /// The request: its method, its path and query, and the request written
    /// whole.
    method: &'static str,
    target: Vec<u8>,
    req: Vec<u8>,
    /// A JSON body being written, and a GraphQL query.
    body: Vec<u8>,
    gql: Vec<u8>,
    /// The body of the last response, and what was found in it.
    page: (usize, usize),
    scratch: Vec<u8>,
    items: Vec<ItemPos>,
    hits: Vec<HitPos>,
    cells: Vec<Cell>,
    keys: Vec<(u32, u32)>,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("host", &self.config.host)
            .field("port", &self.config.port())
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

/// Makes room in `v` for `extra` more bytes, to a power of two, so a
/// request a byte longer than the last does not reallocate.
fn reserve(v: &mut Vec<u8>, extra: usize) {
    let need = v.len().saturating_add(extra);
    if v.capacity() < need {
        v.reserve(need.next_power_of_two() - v.len());
    }
}

/// Whether a value can go in a header as it is.
fn header_safe(s: &str) -> bool {
    !s.bytes().any(|c| c == b'\r' || c == b'\n' || c == 0)
}

/// The server's error, from a status other than 2xx and its body:
/// `{"error":[{"message":...}]}` or `{"code":...,"message":...}`.
pub(crate) fn refused(status: u16, b: &[u8]) -> Error {
    let mut msg = String::new();
    let add = |b: &[u8], s: usize, e: usize, msg: &mut String| -> Result<()> {
        let mut m = String::new();
        json::set_str(b, s, e, &mut m)?;
        if !msg.is_empty() {
            msg.push_str("; ");
        }
        msg.push_str(&m);
        Ok(())
    };
    let start = json::ws(b, 0);
    let parsed = b.get(start) == Some(&b'{')
        && json::object(b, start, |k, s, e| {
            match k {
                b"message" if b.get(s) == Some(&b'"') => add(b, s, e, &mut msg)?,
                b"error" if b.get(s) == Some(&b'[') => {
                    json::array(b, s, |s, _| {
                        if b.get(s) == Some(&b'{') {
                            json::object(b, s, |k, s, e| {
                                if k == b"message" && b.get(s) == Some(&b'"') {
                                    add(b, s, e, &mut msg)?;
                                }
                                Ok(())
                            })?;
                        }
                        Ok(())
                    })?;
                }
                _ => {}
            }
            Ok(())
        })
        .is_ok();
    let message = if parsed && !msg.is_empty() { server_text::<4000>(msg.as_bytes()) } else { server_text::<4000>(b) };
    Error::Db(Box::new(DbError { status, message, graphql: false }))
}

/// Appends `?tenant=...` or `&tenant=...`.
fn tenant(t: &mut Vec<u8>, tenant: &str, first: bool) {
    if !tenant.is_empty() {
        t.push(if first { b'?' } else { b'&' });
        t.extend_from_slice(b"tenant=");
        path_escape(t, tenant.as_bytes());
    }
}

impl<S: Connect> Core<S> {
    /// A client for `config`: connects and asks the server whether it is
    /// ready, which checks the API key.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut c = Core::new(config)?;
        c.meta().await?;
        Ok(c)
    }

    fn new(config: &Config) -> Result<Self> {
        let c = config;
        let unsafe_header = c
            .headers
            .iter()
            .any(|(k, v)| !header_safe(k) || !header_safe(v) || k.is_empty() || k.contains(':') || k.contains(' '));
        if unsafe_header || !header_safe(&c.api_key) || !header_safe(&c.host) {
            return Err(Error::Config("a line break in a setting, or an invalid header name"));
        }
        let mut h = String::new();
        h.push_str("Host: ");
        let default = matches!((c.tls, c.port()), (Tls::Off, 80) | (Tls::Verify | Tls::Insecure, 443));
        if c.host.contains(':') {
            h.push_str(&format!("[{}]", c.host));
        } else {
            h.push_str(&c.host);
        }
        if !default {
            h.push_str(&format!(":{}", c.port()));
        }
        h.push_str("\r\nAccept: application/json\r\n");
        if !c.api_key.is_empty() {
            h.push_str(&format!("Authorization: Bearer {}\r\n", c.api_key));
        }
        for (k, v) in &c.headers {
            h.push_str(&format!("{k}: {v}\r\n"));
        }
        Ok(Core {
            config: config.clone(),
            io: None,
            spare: Vec::new(),
            reopen: false,
            closed: false,
            headers: h.into_bytes(),
            method: "GET",
            target: Vec::with_capacity(256),
            req: Vec::with_capacity(1024),
            body: Vec::with_capacity(1024),
            gql: Vec::with_capacity(512),
            page: (0, 0),
            scratch: Vec::new(),
            items: Vec::new(),
            hits: Vec::new(),
            cells: Vec::new(),
            keys: Vec::new(),
        })
    }

    // ---- the connection ---------------------------------------------------------

    async fn open(&mut self) -> Result<()> {
        let c = &self.config;
        let mut stream = S::connect_tcp(&c.host, c.port(), c.connect_timeout).await?;
        stream.set_timeout(c.connect_timeout)?;
        if c.tls != Tls::Off {
            stream = start_tls(c, &c.host, stream).await?;
        }
        stream.set_timeout(Some(c.read_timeout))?;
        self.io = Some(Io::new(stream, std::mem::take(&mut self.spare)));
        self.reopen = false;
        Ok(())
    }

    /// Closes the connection; the next request opens another.
    fn drop_io(&mut self) {
        if let Some(io) = self.io.take() {
            self.spare = io.close();
        }
    }

    fn check(&mut self) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self.reopen || self.io.as_ref().is_some_and(|io| io.interrupted) {
            // The server asked for it, or a response was left part-read.
            self.drop_io();
        }
        Ok(())
    }

    // ---- requests ---------------------------------------------------------------

    /// Starts a request: its method, and its path from the next calls.
    fn begin(&mut self, method: &'static str) -> &mut Vec<u8> {
        self.method = method;
        self.target.clear();
        &mut self.target
    }

    fn write_request(&mut self, body: Option<&[u8]>) {
        let r = &mut self.req;
        r.clear();
        let len = body.map_or(0, <[u8]>::len);
        reserve(r, len + self.headers.len() + self.target.len() + 64);
        r.extend_from_slice(self.method.as_bytes());
        r.push(b' ');
        r.extend_from_slice(&self.target);
        r.extend_from_slice(b" HTTP/1.1\r\n");
        // Host, Accept, Authorization and the configured headers, written
        // once when the client was made.
        r.extend_from_slice(&self.headers);
        match body {
            Some(body) => {
                r.extend_from_slice(b"Content-Type: application/json\r\nContent-Length: ");
                put_usize(r, body.len());
                r.extend_from_slice(b"\r\n\r\n");
                r.extend_from_slice(body);
            }
            None if matches!(self.method, "POST" | "PUT" | "PATCH") => {
                r.extend_from_slice(b"Content-Length: 0\r\n\r\n");
            }
            None => r.extend_from_slice(b"\r\n"),
        }
    }

    /// Sends the request begun, with `body`, and reads its response's head.
    /// A kept-alive connection the server closed while idle is opened again
    /// and the request sent once more.
    async fn send(&mut self, body: Option<&[u8]>) -> Result<Head> {
        let mut stale_retry = true;
        self.write_request(body);
        loop {
            self.check()?;
            let fresh = self.io.is_none();
            if fresh {
                self.open().await?;
            }
            let Core { io, req, method, .. } = self;
            let Some(io) = io.as_mut() else { return Err(Error::Closed) };
            io.reset();
            let served = io.served;
            let no_body = *method == "HEAD";
            let r = async {
                io.flush(req).await?;
                io.read_head(no_body, |_, _| {}).await
            }
            .await;
            match r {
                Ok(h) => {
                    self.reopen = h.close;
                    return Ok(h);
                }
                Err(e) => {
                    let stale = !fresh && served > 0 && io.got == 0 && matches!(e, Error::Io(_));
                    self.drop_io();
                    if stale && stale_retry {
                        stale_retry = false;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    async fn rest(&mut self, max: usize) -> Result<(usize, usize)> {
        let io = self.io.as_mut().ok_or(Error::Closed)?;
        match io.rest(max).await {
            Ok(r) => Ok(r),
            Err(e) => {
                self.drop_io();
                Err(e)
            }
        }
    }

    fn slice(&self, r: (usize, usize)) -> &[u8] {
        self.io.as_ref().map(|io| io.slice(r)).unwrap_or_default()
    }

    /// Sends the request begun and reads its whole response; returns its
    /// status, its body kept as the page results are read from.
    async fn exchange(&mut self, body: Option<&[u8]>) -> Result<u16> {
        let head = self.send(body).await?;
        let max = if (200..300).contains(&head.status) { self.config.max_response } else { MAX_ERROR };
        self.page = self.rest(max).await?;
        Ok(head.status)
    }

    /// Sends the request begun, with `self.body` if `with_body`, and reads
    /// its whole response, which must be a success.
    async fn call(&mut self, with_body: bool) -> Result<&[u8]> {
        let body = std::mem::take(&mut self.body);
        let r = self.exchange(with_body.then_some(&body[..])).await;
        self.body = body;
        let status = r?;
        let b = self.slice(self.page);
        if (200..300).contains(&status) { Ok(b) } else { Err(refused(status, b)) }
    }

    fn ready(&mut self) -> Result<()> {
        self.check()
    }

    /// Sends the request begun, with `self.body` if `with_body`, and reads
    /// its whole response: its status, the body kept as the page.
    async fn status(&mut self, with_body: bool) -> Result<u16> {
        let body = std::mem::take(&mut self.body);
        let r = self.exchange(with_body.then_some(&body[..])).await;
        self.body = body;
        r
    }

    /// Sends the request begun and reads its response, which must be a
    /// success; its body is not read further.
    async fn done(&mut self, with_body: bool) -> Result<()> {
        self.call(with_body).await.map(drop)
    }

    // ---- the server -------------------------------------------------------------

    pub(crate) async fn meta(&mut self) -> Result<Meta<'_>> {
        self.ready()?;
        self.begin("GET").extend_from_slice(b"/v1/meta");
        self.call(false).await?;
        let Core { io, page, scratch, .. } = self;
        meta(io.as_ref().map(|io| io.slice(*page)).unwrap_or_default(), scratch)
    }

    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.ready()?;
        self.begin("GET").extend_from_slice(b"/v1/.well-known/ready");
        self.done(false).await
    }

    pub(crate) async fn request(&mut self, method: &str, path: &str, body: &str) -> Result<&str> {
        let method = match method {
            "GET" => "GET",
            "HEAD" => "HEAD",
            "POST" => "POST",
            "PUT" => "PUT",
            "PATCH" => "PATCH",
            "DELETE" => "DELETE",
            _ => return Err(Error::Usage("an unknown HTTP method")),
        };
        if !path.starts_with('/') || path.bytes().any(|c| c <= b' ' || c == 0x7f) {
            return Err(Error::Usage("a path starts with / and has no spaces or control characters"));
        }
        self.ready()?;
        self.begin(method).extend_from_slice(path.as_bytes());
        let status = self.exchange((!body.is_empty()).then_some(body.as_bytes())).await?;
        let b = self.slice(self.page);
        if !(200..300).contains(&status) {
            return Err(refused(status, b));
        }
        std::str::from_utf8(b).map_err(|_| Error::Protocol("a response that is not UTF-8"))
    }

    // ---- schema -----------------------------------------------------------------

    pub(crate) async fn create_class(&mut self, class: &str) -> Result<()> {
        if !class.trim_start().starts_with('{') {
            return Err(Error::Usage("a class is a JSON object"));
        }
        self.ready()?;
        self.body.clear();
        reserve(&mut self.body, class.len());
        self.body.extend_from_slice(class.as_bytes());
        self.begin("POST").extend_from_slice(b"/v1/schema");
        self.done(true).await
    }

    fn begin_class(&mut self, method: &'static str, class: &str, rest: &[u8]) -> Result<()> {
        check_name(class)?;
        let t = self.begin(method);
        t.extend_from_slice(b"/v1/schema/");
        t.extend_from_slice(class.as_bytes());
        t.extend_from_slice(rest);
        Ok(())
    }

    pub(crate) async fn class(&mut self, class: &str) -> Result<Option<&str>> {
        self.ready()?;
        self.begin_class("GET", class, b"")?;
        let status = self.status(false).await?;
        let b = self.slice(self.page);
        match status {
            404 => Ok(None),
            200..=299 => std::str::from_utf8(b).map(Some).map_err(|_| Error::Protocol("a response that is not UTF-8")),
            _ => Err(refused(status, b)),
        }
    }

    pub(crate) async fn classes(&mut self) -> Result<&str> {
        self.request("GET", "/v1/schema", "").await
    }

    pub(crate) async fn delete_class(&mut self, class: &str) -> Result<()> {
        self.ready()?;
        self.begin_class("DELETE", class, b"")?;
        self.done(false).await
    }

    pub(crate) async fn add_property(&mut self, class: &str, property: &str) -> Result<()> {
        if !property.trim_start().starts_with('{') {
            return Err(Error::Usage("a property is a JSON object"));
        }
        self.ready()?;
        self.begin_class("POST", class, b"/properties")?;
        self.body.clear();
        self.body.extend_from_slice(property.as_bytes());
        self.done(true).await
    }

    pub(crate) async fn add_tenants(&mut self, class: &str, tenants: &[&str]) -> Result<()> {
        self.ready()?;
        self.begin_class("POST", class, b"/tenants")?;
        let b = &mut self.body;
        b.clear();
        b.push(b'[');
        for (i, t) in tenants.iter().enumerate() {
            if i > 0 {
                b.push(b',');
            }
            b.extend_from_slice(b"{\"name\":");
            json_string(b, t);
            b.push(b'}');
        }
        b.push(b']');
        self.done(true).await
    }

    pub(crate) async fn tenants(&mut self, class: &str) -> Result<&str> {
        self.ready()?;
        self.begin_class("GET", class, b"/tenants")?;
        let b = self.call(false).await?;
        std::str::from_utf8(b).map_err(|_| Error::Protocol("a response that is not UTF-8"))
    }

    pub(crate) async fn delete_tenants(&mut self, class: &str, tenants: &[&str]) -> Result<()> {
        self.ready()?;
        self.begin_class("DELETE", class, b"/tenants")?;
        let b = &mut self.body;
        b.clear();
        b.push(b'[');
        for (i, t) in tenants.iter().enumerate() {
            if i > 0 {
                b.push(b',');
            }
            json_string(b, t);
        }
        b.push(b']');
        self.done(true).await
    }

    // ---- objects ----------------------------------------------------------------

    /// Begins a request to `/v1/objects/{class}/{id}`.
    fn begin_object(&mut self, method: &'static str, class: &str, id: &str) -> Result<()> {
        check_name(class)?;
        check_uuid(id)?;
        let t = self.begin(method);
        t.extend_from_slice(b"/v1/objects/");
        t.extend_from_slice(class.as_bytes());
        t.push(b'/');
        t.extend_from_slice(id.as_bytes());
        Ok(())
    }

    fn write_object(&mut self, obj: &Object<'_>) -> Result<()> {
        self.body.clear();
        reserve(&mut self.body, obj.properties.len() + obj.vector.len() * 12 + obj.vectors.len() + 128);
        obj.write(&mut self.body)
    }

    fn stored(&mut self) -> Result<Stored<'_>> {
        let Core { io, page, scratch, .. } = self;
        stored(io.as_ref().map(|io| io.slice(*page)).unwrap_or_default(), scratch)
    }

    pub(crate) async fn create(&mut self, obj: &Object<'_>) -> Result<Stored<'_>> {
        self.ready()?;
        self.write_object(obj)?;
        self.begin("POST").extend_from_slice(b"/v1/objects");
        self.call(true).await?;
        self.stored()
    }

    pub(crate) async fn get(
        &mut self,
        class: &str,
        id: &str,
        tenant_name: &str,
        with_vector: bool,
    ) -> Result<Option<Stored<'_>>> {
        self.ready()?;
        self.begin_object("GET", class, id)?;
        if with_vector {
            self.target.extend_from_slice(b"?include=vector");
        }
        tenant(&mut self.target, tenant_name, !with_vector);
        let status = self.status(false).await?;
        match status {
            // A missing object is no error, and costs no allocation.
            404 => Ok(None),
            200..=299 => self.stored().map(Some),
            _ => Err(refused(status, self.slice(self.page))),
        }
    }

    pub(crate) async fn exists(&mut self, class: &str, id: &str, tenant_name: &str) -> Result<bool> {
        self.ready()?;
        self.begin_object("HEAD", class, id)?;
        tenant(&mut self.target, tenant_name, true);
        match self.status(false).await? {
            404 => Ok(false),
            200..=299 => Ok(true),
            status => Err(refused(status, self.slice(self.page))),
        }
    }

    async fn put_object(&mut self, method: &'static str, obj: &Object<'_>) -> Result<()> {
        self.ready()?;
        self.begin_object(method, obj.class, obj.id)?;
        tenant(&mut self.target, obj.tenant, true);
        self.write_object(obj)?;
        self.done(true).await
    }

    pub(crate) async fn replace(&mut self, obj: &Object<'_>) -> Result<()> {
        self.put_object("PUT", obj).await
    }

    pub(crate) async fn merge(&mut self, obj: &Object<'_>) -> Result<()> {
        self.put_object("PATCH", obj).await
    }

    pub(crate) async fn delete(&mut self, class: &str, id: &str, tenant_name: &str) -> Result<()> {
        self.ready()?;
        self.begin_object("DELETE", class, id)?;
        tenant(&mut self.target, tenant_name, true);
        self.done(false).await
    }

    // ---- batches ----------------------------------------------------------------

    pub(crate) async fn batch_create(&mut self, batch: &mut Batch) -> Result<BatchResult<'_>> {
        if batch.is_empty() {
            return Err(Error::Usage("an empty batch"));
        }
        self.ready()?;
        let n = batch.n;
        batch.body.extend_from_slice(b"]}");
        self.begin("POST").extend_from_slice(b"/v1/batch/objects");
        // The batch's buffer is the body: swapped in, and back.
        std::mem::swap(&mut self.body, &mut batch.body);
        let r = self.status(true).await;
        std::mem::swap(&mut self.body, &mut batch.body);
        batch.clear();
        let status = r?;
        let Core { io, page, items, scratch, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(refused(status, b));
        }
        batch_items(b, items, scratch, n)?;
        Ok(BatchResult { page: b, scratch, items })
    }

    pub(crate) async fn batch_delete(
        &mut self,
        class: &str,
        filter: &Where<'_>,
        tenant_name: &str,
        dry_run: bool,
    ) -> Result<(u64, u64)> {
        check_name(class)?;
        self.ready()?;
        let b = &mut self.body;
        b.clear();
        b.extend_from_slice(b"{\"match\":{\"class\":");
        json_string(b, class);
        b.extend_from_slice(b",\"where\":");
        filter.write(b, false)?;
        b.extend_from_slice(b"},\"output\":\"minimal\",\"dryRun\":");
        b.extend_from_slice(if dry_run { b"true}" } else { b"false}" });
        self.begin("DELETE").extend_from_slice(b"/v1/batch/objects");
        tenant(&mut self.target, tenant_name, true);
        delete_results(self.call(true).await?)
    }

    // ---- GraphQL ----------------------------------------------------------------

    /// Sends `self.gql` as a GraphQL query, with `variables` (JSON, or empty),
    /// and returns where the answer's data is.
    async fn graphql_call(&mut self, variables: &str) -> Result<(usize, usize)> {
        let variables = variables.trim();
        if !variables.is_empty() && !variables.starts_with('{') {
            return Err(Error::Usage("GraphQL variables are a JSON object"));
        }
        let Core { body, gql, .. } = self;
        body.clear();
        reserve(body, gql.len() + gql.len() / 8 + variables.len() + 32);
        body.extend_from_slice(b"{\"query\":");
        json_string(body, std::str::from_utf8(gql).map_err(|_| Error::Usage("a query that is not UTF-8"))?);
        if !variables.is_empty() {
            body.extend_from_slice(b",\"variables\":");
            body.extend_from_slice(variables.as_bytes());
        }
        body.push(b'}');
        self.begin("POST").extend_from_slice(b"/v1/graphql");
        graphql_data(self.call(true).await?)
    }

    pub(crate) async fn graphql(&mut self, query: &str, variables: &str) -> Result<&str> {
        self.ready()?;
        self.gql.clear();
        self.gql.extend_from_slice(query.as_bytes());
        let (s, e) = self.graphql_call(variables).await?;
        let b = self.slice(self.page);
        Ok(raw(b, (s as u32, e as u32)))
    }

    pub(crate) async fn search(&mut self, req: &GetRequest<'_>) -> Result<Hits<'_>> {
        self.ready()?;
        self.gql.clear();
        req.write(&mut self.gql)?;
        let data = self.graphql_call("").await?;
        let Core { io, page, hits: positions, cells, keys, scratch, .. } = self;
        let b = io.as_ref().map(|io| io.slice(*page)).unwrap_or_default();
        hits(b, data, req.class, positions)?;
        Ok(Hits { page: b, hits: positions, next: 0, cells, keys, scratch })
    }

    pub(crate) async fn count(&mut self, class: &str, filter: Option<&Where<'_>>, tenant_name: &str) -> Result<u64> {
        check_name(class)?;
        self.ready()?;
        let q = &mut self.gql;
        q.clear();
        q.extend_from_slice(b"{Aggregate{");
        q.extend_from_slice(class.as_bytes());
        if filter.is_some() || !tenant_name.is_empty() {
            q.push(b'(');
            if let Some(w) = filter {
                q.extend_from_slice(b"where:");
                w.write(q, true)?;
                q.push(b' ');
            }
            if !tenant_name.is_empty() {
                q.extend_from_slice(b"tenant:");
                json_string(q, tenant_name);
            }
            q.push(b')');
        }
        q.extend_from_slice(b"{meta{count}}}}");
        let data = self.graphql_call("").await?;
        count(self.slice(self.page), data, class.as_bytes())
    }

    // ---- the client -------------------------------------------------------------

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        let dead = self.io.as_mut().is_some_and(|io| io.interrupted || !io.stream.idle_ok());
        if dead {
            self.drop_io();
        }
        !self.closed
    }

    pub(crate) fn close_now(&mut self) {
        self.closed = true;
        self.drop_io();
    }

    pub(crate) fn drop_close(&mut self) {
        self.close_now();
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, host: &str, sock: S) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions { mode, root_cert: config.tls_ca.clone(), client_cert: None, client_key: None };
    sock.start_tls(&options, host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: &str, _: S) -> Result<S> {
    Err(Error::Config("HTTPS needs this crate's tls feature"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors() {
        let e = refused(422, br#"{"error":[{"message":"class name Book already exists"},{"message":"two"}]}"#);
        let d = e.as_db().unwrap();
        assert_eq!((d.status, d.message.as_str(), d.graphql), (422, "class name Book already exists; two", false));
        assert!(e.is_unprocessable());
        assert_eq!(
            refused(415, br#"{"code":415,"message":"unsupported"}"#).to_string(),
            "weaviate: HTTP 415: unsupported"
        );
        assert_eq!(refused(502, b"Bad Gateway").to_string(), "weaviate: HTTP 502: Bad Gateway");
        assert!(refused(404, b"").is_not_found());
    }
}
