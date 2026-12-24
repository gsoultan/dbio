//! The connection: the login, requests, and the token stream of replies.

use crate::cache::{Cache, NO_HANDLE, StmtInfo};
use crate::config::{Config, Encrypt};
use crate::error::{DbError, Error, Result};
use crate::io::{Io, MAX_LOGIN_REPLY, Wire};
use crate::proto::types as ty;
use crate::proto::*;
use crate::row::{Column, FromRow, Loc, Params, Row, Span, undecodable};
use crate::types::{Collation, Kind, TypeInfo, char_to_utf8};
use dbio_core::connect::Connect;
use dbio_core::transport::Transport;

/// Where a result's columns are kept.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Source {
    /// The connection's own list, for SQL batches and later results.
    Last,
    /// A cached statement's slot, for its first result.
    Stmt(u32),
}

/// What the token stream holds next.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Tok {
    /// A COLMETADATA, its body unread.
    Meta,
    /// A ROW, or an NBCROW, its body unread.
    Row(bool),
    /// The end of one call of an RPC batch.
    CallEnd,
    /// The end of the reply.
    End,
}

/// The encryption PRELOGIN asks for, and what the server's answer means.
const ENCRYPT_OFF: u8 = 0;
const ENCRYPT_ON: u8 = 1;
const ENCRYPT_NOT_SUP: u8 = 2;
const ENCRYPT_REQ: u8 = 3;

/// Whether TLS is used, and whether for the whole session (else only for
/// the login), given what the client asked for and the server answered.
pub(crate) fn negotiate(want: Encrypt, server: u8) -> Result<(bool, bool)> {
    match (want, server) {
        (Encrypt::Off, ENCRYPT_NOT_SUP) => Ok((false, false)),
        (_, ENCRYPT_NOT_SUP) => {
            Err(Error::Auth("the server does not support encryption; set encrypt=disable to log in without it"))
        }
        (Encrypt::Off, _) => Err(Error::Auth("the server requires encryption, and encrypt=disable refuses it")),
        (Encrypt::On, _) | (_, ENCRYPT_ON) | (_, ENCRYPT_REQ) => Ok((true, true)),
        _ => Ok((true, false)),
    }
}

/// The protocol state of a connection over a transport `S`: everything a
/// connection does, written once as `async` code. The blocking
/// [`Conn`](crate::Conn) runs it over a blocking socket; the kinetio one
/// over kinetio's.
pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    /// The configured I/O timeout, put back after a longer wait.
    pub(crate) io_timeout: Option<std::time::Duration>,
    pub(crate) cache: Cache,
    pub(crate) spans: Vec<Span>,
    /// Values sent in chunks, gathered.
    pub(crate) arena: Vec<u8>,
    /// Text values converted to UTF-8.
    pub(crate) text: Vec<u8>,
    /// The columns of results that are not a cached statement's: the first
    /// `last_n`. The list is never shortened, so that the names' memory is
    /// reused, and `last_meta` is the COLMETADATA they were read from.
    last_cols: Vec<Column>,
    last_n: usize,
    last_meta: Vec<u8>,
    /// Where the columns of the result being read are; `None` before the
    /// reply's first COLMETADATA.
    pub(crate) src: Option<Source>,

    // The reply being read.
    ended: bool,
    affected: u64,
    last_affected: u64,
    errs: Option<Box<DbError>>,
    /// Integrated security's context while the login runs, and the
    /// server's last SSPI token.
    #[cfg(feature = "gssapi")]
    gss: Option<dbio_core::gss::Client>,
    #[cfg(feature = "gssapi")]
    sspi_in: Vec<u8>,
    /// Set between a COLMETADATA and the DONE that ends its rows, whose
    /// count is of rows returned, not changed.
    in_result: bool,
    /// Whether an ENVCHANGE began a transaction in this reply.
    began: bool,
    /// The cached statement the reply's first COLMETADATA belongs to.
    pub(crate) meta_slot: Option<u32>,
    /// The cache slot waiting for the handle `sp_prepexec` returns.
    pub(crate) pending: Option<u32>,
    /// The cached statement the request ran, prepared earlier.
    ran: Option<u32>,
    /// In a batch, a DONEPROC ends a call.
    pub(crate) call_ends: bool,

    // The transaction.
    /// The descriptor of the open transaction; zero outside one.
    tx: [u8; 8],
    pub(crate) tx_depth: u32,
    /// Set while a transaction's `BEGIN` waits to go out with its first statement.
    pub(crate) pending_begin: bool,
    sent_begin: bool,
    pub(crate) begin_sql: &'static str,
    /// The transaction set an isolation level, which outlives it in SQL
    /// Server: its end sets the default back.
    pub(crate) restore_isolation: bool,
    /// The server rolled back the open transaction on its own.
    pub(crate) aborted: bool,

    /// Handles of statements the cache let go of, released with the next RPC.
    pub(crate) unprep: Vec<i32>,
    /// A statement's parameter declaration and values, encoded.
    pub(crate) decl: Vec<u8>,
    pub(crate) pbuf: Vec<u8>,
    database: String,
    /// Where Azure SQL's gateway sent the login: the server and port to
    /// connect to in its place.
    route: Option<(String, u16)>,
    server_version: u32,
    max_value: usize,
    pub(crate) broken: bool,
    pub(crate) scratch: String,
    /// Always Encrypted, when on; and whether the result being read has
    /// encrypted columns.
    #[cfg(feature = "always-encrypted")]
    pub(crate) ae: Option<Box<crate::ae::State>>,
    #[cfg(feature = "always-encrypted")]
    encrypted: bool,

    // Work dropped unfinished, settled before the next request.
    /// The rest of the reply being read.
    pub(crate) owed_rest: bool,
    /// Whole replies to requests already sent.
    pub(crate) owed_replies: u32,
    /// A transaction's rollback, at this depth, still to send.
    pub(crate) owed_rollback: Option<u32>,

    pub(crate) batch: crate::batch::BatchState,
    /// A bulk load's state and its reused buffers.
    pub(crate) bulk: crate::bulk::Bulk,
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("database", &self.database)
            .field("server_version", &self.server_version)
            .field("tx_depth", &self.tx_depth)
            .field("broken", &self.broken)
            .finish_non_exhaustive()
    }
}

/// Writes `v` at `at` in `buf`, if it fits.
#[inline]
fn put_at(buf: &mut [u8], at: usize, v: &[u8]) {
    if let Some(d) = buf.get_mut(at..at + v.len()) {
        d.copy_from_slice(v);
    }
}

/// The start of a call to a system procedure, by id.
#[inline]
pub(crate) fn put_proc(out: &mut Vec<u8>, id: u16) {
    let [a, b] = id.to_le_bytes();
    out.extend_from_slice(&[0xff, 0xff, a, b, 0, 0]);
}

/// An unnamed input `int` parameter.
#[inline]
pub(crate) fn put_int_param(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&[0, 0, ty::INTN, 4, 4]);
    out.extend_from_slice(&v.to_le_bytes());
}

/// An unnamed input `nvarchar` parameter: `(4000)`, or `(max)` past it.
#[inline]
pub(crate) fn put_text_param(out: &mut Vec<u8>, s: &str) {
    put_nvarchar_param(out, 2 * utf16_len(s), |out| put_utf16(out, s));
}

/// An unnamed input `nvarchar` parameter of ASCII bytes.
#[inline]
pub(crate) fn put_ascii_param(out: &mut Vec<u8>, s: &[u8]) {
    put_nvarchar_param(out, 2 * s.len(), |out| {
        out.reserve(2 * s.len());
        for &c in s {
            out.extend_from_slice(&[c, 0]);
        }
    });
}

#[inline]
fn put_nvarchar_param(out: &mut Vec<u8>, n: usize, body: impl FnOnce(&mut Vec<u8>)) {
    if n <= 8000 {
        out.extend_from_slice(&[0, 0, ty::NVARCHAR, 0x40, 0x1f, 0, 0, 0, 0, 0]);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        body(out);
    } else {
        out.extend_from_slice(&[0, 0, ty::NVARCHAR, 0xff, 0xff, 0, 0, 0, 0, 0]);
        out.extend_from_slice(&(n as u64).to_le_bytes());
        // One chunk; SQL text past 4 GiB is not a thing a server takes.
        out.extend_from_slice(&(n.min(u32::MAX as usize) as u32).to_le_bytes());
        body(out);
        out.extend_from_slice(&0u32.to_le_bytes());
    }
}

/// How a statement with parameters goes out.
pub(crate) enum Call {
    /// `sp_execute` of a statement prepared earlier.
    Execute(u32, i32),
    /// `sp_prepexec`, which prepares it and runs it, into this cache slot.
    PrepExec(u32),
    /// `sp_executesql`, preparing nothing.
    ExecuteSql,
}

impl Call {
    /// The cache slots the reply fills in: the first result's columns, the
    /// handle `sp_prepexec` returns, and the statement run on a handle.
    pub(crate) fn slots(&self) -> (Option<u32>, Option<u32>, Option<u32>) {
        match *self {
            Call::Execute(slot, _) => (Some(slot), None, Some(slot)),
            Call::PrepExec(slot) => (Some(slot), Some(slot), None),
            Call::ExecuteSql => (None, None, None),
        }
    }
}

impl<S: Connect> Core<S> {
    /// Connects with a [`Config`], following the redirects of Azure SQL's
    /// gateway (a routing ENVCHANGE at login) to the server it names.
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut conn = Self::connect_once(config).await?;
        let mut routed: Option<Config> = None;
        for _ in 0..4 {
            let Some((host, port)) = conn.route.take() else { return Ok(conn) };
            conn.io.stream.shutdown();
            let mut next = routed.take().unwrap_or_else(|| config.clone());
            next.host = host;
            next.port = port;
            next.port_given = true;
            next.instance = None;
            conn = Self::connect_once(&next).await?;
            routed = Some(next);
        }
        conn.io.stream.shutdown();
        Err(Error::Protocol("redirected more than four times"))
    }

    /// A core on `io` with nothing read or sent yet.
    fn blank(
        io: Io<S>,
        io_timeout: Option<std::time::Duration>,
        cache_capacity: usize,
        max_value: usize,
        #[cfg(feature = "always-encrypted")] ae: Option<Box<crate::ae::State>>,
    ) -> Self {
        Core {
            io,
            io_timeout,
            cache: Cache::new(cache_capacity),
            spans: Vec::with_capacity(16),
            arena: Vec::new(),
            text: Vec::with_capacity(1024),
            last_cols: Vec::new(),
            last_n: 0,
            last_meta: Vec::new(),
            src: None,
            ended: true,
            affected: 0,
            last_affected: 0,
            errs: None,
            #[cfg(feature = "gssapi")]
            gss: None,
            #[cfg(feature = "gssapi")]
            sspi_in: Vec::new(),
            in_result: false,
            began: false,
            meta_slot: None,
            pending: None,
            ran: None,
            call_ends: false,
            tx: [0; 8],
            tx_depth: 0,
            pending_begin: false,
            sent_begin: false,
            begin_sql: "",
            restore_isolation: false,
            aborted: false,
            unprep: Vec::new(),
            decl: Vec::with_capacity(256),
            pbuf: Vec::with_capacity(1024),
            database: String::new(),
            server_version: 0,
            route: None,
            max_value,
            broken: false,
            scratch: String::new(),
            #[cfg(feature = "always-encrypted")]
            ae,
            #[cfg(feature = "always-encrypted")]
            encrypted: false,
            owed_rest: false,
            owed_replies: 0,
            owed_rollback: None,
            batch: Default::default(),
            bulk: Default::default(),
        }
    }

    /// Another MARS session on this connection, ready for statements: the
    /// connection's login and database, a statement cache of its own.
    pub(crate) async fn mars_session(&mut self) -> Result<Self> {
        self.check().await?;
        let Wire::Mars(s) = &self.io.stream else {
            return Err(Error::Config(
                "a MARS session needs a connection made with MARS on (MultipleActiveResultSets=true)",
            ));
        };
        let mut io = Io::new(Wire::Mars(s.another()?));
        io.packet_size = self.io.packet_size;
        io.cancel_on_timeout = true;
        #[cfg(feature = "always-encrypted")]
        let ae = self.ae.as_ref().map(|a| {
            let mut st = Box::<crate::ae::State>::default();
            st.keys.providers = a.keys.providers.clone();
            st.acked = a.acked;
            st
        });
        let mut c = Self::blank(
            io,
            self.io_timeout,
            self.cache.capacity(),
            self.max_value,
            #[cfg(feature = "always-encrypted")]
            ae,
        );
        c.server_version = self.server_version;
        c.database.clone_from(&self.database);
        Ok(c)
    }

    async fn connect_once(config: &Config) -> Result<Self> {
        let port = match &config.instance {
            Some(name) if !config.port_given => {
                crate::browser::instance_port(&config.host, name, config.connect_timeout)?
            }
            _ => config.port,
        };
        let mut stream = S::connect_tcp(&config.host, port, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        #[cfg(feature = "always-encrypted")]
        let ae = config.column_encryption.then(|| {
            let mut st = Box::<crate::ae::State>::default();
            st.keys.providers = config.key_stores.clone();
            st
        });
        let mut conn = Self::blank(
            Io::new(Wire::Plain(stream)),
            config.io_timeout,
            config.statement_cache_capacity,
            config.max_value_size,
            #[cfg(feature = "always-encrypted")]
            ae,
        );
        #[cfg(not(feature = "always-encrypted"))]
        if config.column_encryption {
            conn.io.stream.shutdown();
            return Err(Error::Config("Always Encrypted needs the always-encrypted feature"));
        }
        if let Err(e) = conn.login(config).await {
            conn.broken = true;
            conn.io.stream.shutdown();
            return Err(e);
        }
        #[cfg(feature = "always-encrypted")]
        if conn.ae.as_ref().is_some_and(|a| !a.acked) {
            conn.io.stream.shutdown();
            return Err(Error::Encryption("the server does not take Always Encrypted".into()));
        }
        conn.io.stream.set_timeout(config.io_timeout)?;
        conn.io.cancel_on_timeout = true;
        Ok(conn)
    }

    /// PRELOGIN, TLS as agreed, LOGIN7 and its reply.
    async fn login(&mut self, config: &Config) -> Result<()> {
        let (server, fed_auth) = self.prelogin(config).await?;
        let (tls, full) = negotiate(config.encrypt, server)?;
        // An access token goes only to a server that takes federated
        // authentication, its answer echoed back.
        let fed_echo = match (&config.access_token, fed_auth) {
            (None, _) => false,
            (Some(_), Some(v)) => v != 0,
            (Some(_), None) => return Err(Error::Config("the server does not take an access token (Entra ID)")),
        };
        if config.access_token.is_some() && !tls {
            return Err(Error::Config("an access token is sent over TLS only: encrypt=disable cannot carry one"));
        }
        if tls {
            self.start_tls(config).await?;
        }
        let sspi = self.start_sspi(config)?;
        self.write_login7(config, &sspi, fed_echo)?;
        self.io.send(PKT_LOGIN7).await?;
        if tls && !full {
            // Only the login was to be encrypted: the reply comes in the clear.
            self.stop_tls();
        }
        self.reset_reply();
        self.io.start_reply();
        if self.advance().await? != Tok::End {
            return Err(Error::Protocol("a result in reply to the login"));
        }
        #[cfg(feature = "gssapi")]
        {
            // Integrated security: each SSPI token the server sends is
            // answered with the context's next, until it accepts.
            let mut rounds = 0;
            while self.gss.is_some() && !self.sspi_in.is_empty() && self.errs.is_none() {
                rounds += 1;
                if rounds > 10 {
                    return Err(Error::Protocol("the SSPI exchange did not finish"));
                }
                let theirs = std::mem::take(&mut self.sspi_in);
                let ctx = self.gss.as_mut().ok_or(Error::Closed)?;
                let ours = ctx.step(&theirs).map_err(|e| Error::Kerberos(e.0.into()))?;
                self.io.begin();
                self.io.wbuf.extend_from_slice(&ours);
                self.io.send(PKT_SSPI).await?;
                self.reset_reply();
                self.io.start_reply();
                if self.advance().await? != Tok::End {
                    return Err(Error::Protocol("a result in reply to the login"));
                }
            }
            self.gss = None;
        }
        if let Some(e) = self.errs.take() {
            return Err(Error::Db(e));
        }
        if self.server_version == 0 {
            return Err(Error::Protocol("the server ended the login without accepting it"));
        }
        if config.mars {
            // Once logged in, everything goes through SMP sessions, this
            // connection's the first, as ADO.NET does.
            let wire = std::mem::replace(&mut self.io.stream, Wire::Gone);
            self.io.stream = Wire::Mars(crate::mars::Session::start(wire)?);
        }
        Ok(())
    }

    /// Sends PRELOGIN and returns the encryption the server answers, and
    /// its FEDAUTHREQUIRED if it sent one.
    async fn prelogin(&mut self, config: &Config) -> Result<(u8, Option<u8>)> {
        let want = match config.encrypt {
            Encrypt::Login => ENCRYPT_OFF,
            Encrypt::On => ENCRYPT_ON,
            Encrypt::Off => ENCRYPT_NOT_SUP,
        };
        // VERSION, ENCRYPTION, INSTOPT, THREADID and MARS, then their data;
        // FEDAUTHREQUIRED too with an access token.
        let all: [(u8, &[u8]); 6] = [
            (0, &[1, 0, 0, 0, 0, 0]),
            (1, &[want]),
            (2, &[0]),
            (3, &[0, 0, 0, 0]),
            (4, &[u8::from(config.mars)]),
            (6, &[1]),
        ];
        let options = all.get(..if config.access_token.is_some() { 6 } else { 5 }).unwrap_or_default();
        let io = &mut self.io;
        io.begin();
        let mut offset = 5 * options.len() + 1;
        for &(token, data) in options {
            io.wbuf.push(token);
            io.wbuf.extend_from_slice(&(offset as u16).to_be_bytes());
            io.wbuf.extend_from_slice(&(data.len() as u16).to_be_bytes());
            offset += data.len();
        }
        io.wbuf.push(0xff);
        for (_, data) in options {
            io.wbuf.extend_from_slice(data);
        }
        io.send(PKT_PRELOGIN).await?;
        let (s, e) = io.read_message(MAX_LOGIN_REPLY).await?;
        io.end_reply();
        let reply = io.bytes(s, e);
        let mut i = 0;
        let (mut encryption, mut fed_auth) = (None, None);
        while let Some(&[token, o0, o1, n0, n1]) = reply.get(i..i + 5) {
            if token == 0xff {
                break;
            }
            let off = u16::from_be_bytes([o0, o1]) as usize;
            let v = if u16::from_be_bytes([n0, n1]) >= 1 { reply.get(off).copied() } else { None };
            match token {
                1 => encryption = v,
                6 => fed_auth = v,
                _ => {}
            }
            i += 5;
        }
        let encryption = encryption.ok_or(Error::Protocol("the PRELOGIN reply has no encryption option"))?;
        Ok((encryption, fed_auth))
    }

    #[cfg(feature = "tls")]
    async fn start_tls(&mut self, config: &Config) -> Result<()> {
        if self.io.has_buffered() {
            return Err(Error::Protocol("the server sent data before the TLS handshake"));
        }
        match std::mem::replace(&mut self.io.stream, Wire::Gone) {
            Wire::Plain(s) => {
                let layer = crate::tls::TlsLayer::handshake(config, s).await?;
                self.io.stream = Wire::Tls(Box::new(layer));
                Ok(())
            }
            other => {
                self.io.stream = other;
                Err(Error::Protocol("TLS started twice"))
            }
        }
    }

    #[cfg(not(feature = "tls"))]
    async fn start_tls(&mut self, _: &Config) -> Result<()> {
        Err(Error::Config("the server asks for TLS, which needs this crate's tls feature; or set encrypt=disable"))
    }

    fn stop_tls(&mut self) {
        #[cfg(feature = "tls")]
        {
            fn plain<S: Connect>(w: &mut Wire<S>) {
                if let Wire::Tls(t) = std::mem::replace(w, Wire::Gone) {
                    *w = Wire::Plain(t.into_inner());
                }
            }
            match &mut self.io.stream {
                Wire::Mars(s) => {
                    let _ = s.with_wire(plain);
                }
                w => plain(w),
            }
        }
    }

    /// With integrated security, starts the Kerberos context: its first
    /// token goes in LOGIN7.
    #[cfg(feature = "gssapi")]
    fn start_sspi(&mut self, config: &Config) -> Result<Vec<u8>> {
        if !config.integrated {
            return Ok(Vec::new());
        }
        let target = config.service_principal();
        let opts = dbio_core::gss::Options { negotiate: true, no_mutual: false };
        let (ctx, token) = dbio_core::gss::Client::new(&target, None, opts).map_err(|e| Error::Kerberos(e.0.into()))?;
        self.gss = Some(ctx);
        Ok(token)
    }

    #[cfg(not(feature = "gssapi"))]
    fn start_sspi(&mut self, config: &Config) -> Result<Vec<u8>> {
        if config.integrated {
            return Err(Error::Kerberos("integrated security needs the gssapi feature".into()));
        }
        Ok(Vec::new())
    }

    /// Writes LOGIN7: a fixed part of 94 bytes, then the strings it points
    /// to, then the SSPI token of integrated security, if any.
    fn write_login7(&mut self, config: &Config, sspi: &[u8], fed_echo: bool) -> Result<()> {
        const FIXED: usize = 94;
        let (user, password) = if config.integrated || config.access_token.is_some() {
            ("", "")
        } else {
            (&*config.user, &*config.password)
        };
        let strs: [&str; 9] = [
            "",               // HostName
            user,             // UserName
            password,         // Password
            &config.app_name, // AppName
            &config.host,     // ServerName
            "",               // extension
            "dbio",           // CltIntName
            "",               // Language
            &config.database, // Database
        ];
        if strs.iter().any(|s| utf16_len(s) > 128) {
            return Err(Error::Config("a user, password, application, server or database name longer than 128"));
        }
        let mut fixed = [0u8; FIXED];
        put_at(&mut fixed, 4, &TDS_VERSION.to_le_bytes());
        put_at(&mut fixed, 8, &u32::from(config.packet_size).to_le_bytes());
        put_at(&mut fixed, 12, &0x0100_0000u32.to_le_bytes());
        put_at(&mut fixed, 16, &std::process::id().to_le_bytes());
        // USE_DB, INIT_DB_FATAL, SET_LANG; INIT_LANG_FATAL, ODBC.
        // With integrated security, fIntSecurity too.
        put_at(&mut fixed, 24, &[0xe0, if config.integrated { 0x83 } else { 0x03 }]);
        put_at(&mut fixed, 32, &0x0409u32.to_le_bytes());
        let io = &mut self.io;
        io.begin();
        io.wbuf.extend_from_slice(&fixed);
        let mut offset = FIXED;
        for (i, s) in strs.iter().enumerate() {
            let pos = 36 + 4 * i;
            put_at(&mut fixed, pos, &(offset as u16).to_le_bytes());
            put_at(&mut fixed, pos + 2, &(utf16_len(s) as u16).to_le_bytes());
            let before = io.wbuf.len();
            put_utf16(&mut io.wbuf, s);
            if i == 2 {
                // The password, scrambled as LOGIN7 carries it: not
                // encryption, which is why the login goes over TLS.
                for b in io.wbuf.get_mut(before..).unwrap_or_default() {
                    *b = b.rotate_right(4) ^ 0xa5;
                }
            }
            offset += io.wbuf.len() - before;
        }
        // ClientID at 72; then SSPI, AtchDBFile and ChangePassword.
        let sspi_len = u16::try_from(sspi.len()).map_err(|_| Error::Protocol("an SSPI token over 64 KiB"))?;
        put_at(&mut fixed, 78, &(offset as u16).to_le_bytes());
        put_at(&mut fixed, 80, &sspi_len.to_le_bytes());
        io.wbuf.extend_from_slice(sspi);
        offset += sspi.len();
        for pos in [82, 86] {
            put_at(&mut fixed, pos, &(offset as u16).to_le_bytes());
        }
        if config.column_encryption || config.access_token.is_some() {
            // The extension: four bytes, the offset of the FeatureExt
            // list. It follows everything else, in place of the empty
            // string.
            put_at(&mut fixed, 27, &[0x10]);
            put_at(&mut fixed, 56, &(offset as u16).to_le_bytes());
            put_at(&mut fixed, 58, &4u16.to_le_bytes());
            let ext = offset + 4;
            io.wbuf.extend_from_slice(&(ext as u32).to_le_bytes());
            let list = io.wbuf.len();
            if config.column_encryption {
                // Column encryption, version 1.
                io.wbuf.extend_from_slice(&[0x04, 1, 0, 0, 0, 1]);
            }
            if let Some(token) = &config.access_token {
                // Federated authentication with a security token: the
                // library (1) and the echo, then the token in UTF-16.
                let n = 2 * utf16_len(token);
                let n32 = u32::try_from(n).map_err(|_| Error::Config("an access token over 2 GiB"))?;
                io.wbuf.push(0x02);
                io.wbuf.extend_from_slice(&(n32 + 5).to_le_bytes());
                io.wbuf.push(0x01 << 1 | u8::from(fed_echo));
                io.wbuf.extend_from_slice(&n32.to_le_bytes());
                put_utf16(&mut io.wbuf, token);
            }
            io.wbuf.push(0xff);
            offset = ext + (io.wbuf.len() - list);
        }
        put_at(&mut fixed, 0, &(offset as u32).to_le_bytes());
        put_at(&mut io.wbuf, HEADER, &fixed);
        Ok(())
    }

    // ---- the connection's state -------------------------------------------

    /// Marks the connection unusable after an error that leaves it in an
    /// unknown state.
    #[cold]
    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if self.io.cancelled {
            // The reply was cut short by a cancel: nothing more to read.
            self.ended = true;
        }
        if e.is_fatal() {
            self.broken = true;
            self.io.stream.shutdown();
        }
        e
    }

    /// Fails on a closed connection; otherwise reads what dropped work
    /// still has coming, so a new request can be written.
    #[inline]
    pub(crate) async fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.broken = true;
        }
        if self.broken {
            return Err(Error::Closed);
        }
        if self.io.cancelled {
            self.after_cancel().await?;
        }
        if self.bulk.dropped {
            // A bulk load dropped unfinished.
            self.bulk_abort().await?;
        }
        if self.owed_rest || self.owed_replies > 0 || self.owed_rollback.is_some() {
            match self.settle().await {
                Err(Error::Cancelled) => self.after_cancel().await?,
                r => r?,
            }
        }
        if self.io.owed_ack {
            self.late_cancel().await?;
        }
        Ok(())
    }

    /// Reads the acknowledgement of a cancel token's ATTENTION that reached
    /// the server after the reply it meant to stop had ended.
    #[cold]
    async fn late_cancel(&mut self) -> Result<()> {
        self.io.owed_ack = false;
        if let Err(e) = self.io.read_to_attention_ack().await {
            return Err(self.fatal(e));
        }
        self.io.cancel_tx = None;
        Ok(())
    }

    /// [`check`](Self::check), and refuses statements in a transaction the
    /// server rolled back.
    #[inline]
    pub(crate) async fn ready(&mut self) -> Result<()> {
        self.check().await?;
        if self.aborted && self.tx_depth > 0 {
            return Err(Error::TxAborted);
        }
        Ok(())
    }

    /// Reads and discards the replies dropped work left, then sends a
    /// rollback a dropped transaction left to send.
    #[cold]
    pub(crate) async fn settle(&mut self) -> Result<()> {
        if std::mem::take(&mut self.owed_rest) {
            self.drain().await?;
        }
        while self.owed_replies > 0 {
            self.owed_replies -= 1;
            self.reset_reply();
            self.io.start_reply();
            self.drain().await?;
        }
        if let Some(depth) = self.owed_rollback.take() {
            let sql = self.rollback_sql(depth);
            let r = self.batch_sql(&sql).await;
            self.scratch = sql;
            if let Err(e) = r {
                if e.is_fatal() {
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// Forgets a cancelled request, and rolls back a transaction it may
    /// have left: what ran before the cancel is unknown, so one open at the
    /// time ends, and its end reports it.
    #[cold]
    async fn after_cancel(&mut self) -> Result<()> {
        self.io.cancelled = false;
        self.owed_rest = false;
        self.owed_replies = 0;
        self.owed_rollback = None;
        self.reset_reply();
        self.pending_begin = false;
        // The descriptor the dropped replies gave, else the one held, else
        // none: a wrong one is refused, and the next is tried.
        let held = self.tx;
        let tries = [self.io.cancel_tx.take().unwrap_or(held), held, [0; 8]];
        let sql = self.rollback_sql(1);
        let mut r = Ok(0);
        // A cancel token's next cancel is for the caller's next statement,
        // not this rollback: were it stopped often enough, the connection
        // would have to be closed.
        self.io.shielded = true;
        for (i, d) in tries.iter().enumerate() {
            if tries.get(..i).is_some_and(|t| t.contains(d)) {
                continue;
            }
            self.tx = *d;
            r = self.batch_sql(&sql).await;
            // A cancel token may stop the rollback too: it runs again.
            for _ in 0..8 {
                if !matches!(r, Err(Error::Cancelled)) {
                    break;
                }
                self.io.cancelled = false;
                self.reset_reply();
                r = self.batch_sql(&sql).await;
            }
            if !matches!(r, Err(Error::Db(_))) {
                break;
            }
        }
        self.io.shielded = false;
        self.scratch = sql;
        self.tx = [0; 8];
        self.aborted = self.tx_depth > 0;
        if r.is_err() {
            self.broken = true;
            self.io.stream.shutdown();
        }
        r.map(drop)
    }

    /// Whether the connection can no longer be used.
    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    /// Whether the connection is idle, with no transaction, nothing queued
    /// and nothing unread: what a pool may lend again as it is.
    pub(crate) fn is_idle(&self) -> bool {
        !self.is_closed()
            && self.tx_depth == 0
            && !self.pending_begin
            && self.tx == [0; 8]
            && !self.owed_rest
            && self.owed_replies == 0
            && self.owed_rollback.is_none()
            && !self.bulk.open
    }

    pub(crate) fn in_transaction(&self) -> bool {
        let owed = self.owed_rest || self.owed_replies > 0 || self.owed_rollback.is_some();
        // A rollback still to be read or sent ends the one the server holds.
        self.tx_depth > 0 || self.pending_begin || (self.tx != [0; 8] && !owed)
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        if self.is_closed() || self.io.has_buffered() || !self.io.stream.idle_ok() {
            self.broken = true;
        }
        !self.broken
    }

    pub(crate) fn affected_rows(&self) -> u64 {
        self.last_affected
    }

    pub(crate) fn database(&self) -> &str {
        &self.database
    }

    /// The server's version: major, minor and build.
    pub(crate) fn server_version(&self) -> (u8, u8, u16) {
        let [major, minor, b0, b1] = self.server_version.to_be_bytes();
        (major, minor, u16::from_be_bytes([b0, b1]))
    }

    pub(crate) fn is_encrypted(&self) -> bool {
        self.io.stream.is_encrypted()
    }

    // ---- requests ---------------------------------------------------------

    /// Starts a message with ALL_HEADERS: the transaction descriptor, and
    /// one outstanding request.
    #[inline]
    pub(crate) fn all_headers(&mut self) {
        self.io.begin();
        self.io.wbuf.extend_from_slice(&[22, 0, 0, 0, 18, 0, 0, 0, 2, 0]);
        self.io.wbuf.extend_from_slice(&self.tx);
        self.io.wbuf.extend_from_slice(&[1, 0, 0, 0]);
    }

    /// Writes a SQL batch, after the `BEGIN` of a transaction waiting to begin.
    #[inline]
    pub(crate) fn write_batch(&mut self, sql: &str) {
        self.all_headers();
        if std::mem::take(&mut self.pending_begin) {
            put_utf16(&mut self.io.wbuf, self.begin_sql);
            put_utf16(&mut self.io.wbuf, ";\n");
            self.sent_begin = true;
        }
        put_utf16(&mut self.io.wbuf, sql);
    }

    /// Starts an RPC request: ALL_HEADERS, then the `sp_unprepare` of the
    /// statements the cache let go of.
    #[inline]
    pub(crate) fn rpc_start(&mut self) {
        self.all_headers();
        for &h in &self.unprep {
            put_proc(&mut self.io.wbuf, PROC_UNPREPARE);
            put_int_param(&mut self.io.wbuf, h);
            self.io.wbuf.push(BATCH_FLAG);
        }
        self.unprep.clear();
    }

    /// Forgets what the last reply said, before a request.
    #[inline]
    pub(crate) fn reset_reply(&mut self) {
        self.ended = false;
        self.affected = 0;
        self.errs = None;
        self.in_result = false;
        self.began = false;
        self.src = None;
        self.meta_slot = None;
        self.pending = None;
        self.ran = None;
        self.call_ends = false;
    }

    /// Forgets what the last call of a batch said.
    #[inline]
    pub(crate) fn reset_call(&mut self) {
        self.affected = 0;
        self.errs = None;
        self.in_result = false;
    }

    /// Sends the request in the write buffer and starts its reply.
    #[inline]
    pub(crate) async fn send_req(&mut self, typ: u8) -> Result<()> {
        self.reset_reply();
        if let Err(e) = self.io.send(typ).await {
            return Err(self.fatal(e));
        }
        self.io.start_reply();
        Ok(())
    }

    /// Sends a transaction's `BEGIN` on its own: an RPC cannot carry it.
    pub(crate) async fn flush_begin(&mut self) -> Result<()> {
        self.write_batch("");
        self.send_req(PKT_SQL_BATCH).await?;
        self.drain().await?;
        self.reply_result().map(drop)
    }

    /// Decides how a statement with parameters, encoded in `decl` and
    /// `pbuf`, goes out.
    pub(crate) fn plan(&mut self, sql: &str, in_batch: bool) -> Result<Call> {
        if !self.cache.enabled() {
            return Ok(Call::ExecuteSql);
        }
        if let Some(slot) = self.cache.lookup(sql) {
            let info = self.cache.info(slot)?;
            if info.handle == NO_HANDLE {
                // Being prepared in this very batch.
                return Ok(Call::ExecuteSql);
            }
            if *info.decl == *self.decl {
                return Ok(Call::Execute(slot, info.handle));
            }
            if in_batch {
                // An earlier call of the batch may run on the handle.
                return Ok(Call::ExecuteSql);
            }
            // Prepared for parameters of other types: let it go.
            if let Some(h) = self.cache.remove(slot) {
                self.unprep.push(h);
            }
        }
        if let Some(h) = self.cache.evict() {
            self.unprep.push(h);
        }
        let slot = self.cache.insert(StmtInfo {
            handle: NO_HANDLE,
            sql: sql.into(),
            decl: self.decl.as_slice().into(),
            meta: Vec::new(),
            columns: Vec::new(),
        });
        Ok(Call::PrepExec(slot))
    }

    /// Writes one call of a statement with parameters into `out`.
    pub(crate) fn write_call(out: &mut Vec<u8>, call: &Call, sql: &str, decl: &[u8], params: &[u8]) {
        match *call {
            Call::Execute(_, handle) => {
                put_proc(out, PROC_EXECUTE);
                put_int_param(out, handle);
            }
            Call::PrepExec(_) => {
                put_proc(out, PROC_PREPEXEC);
                // The handle, an output parameter.
                out.extend_from_slice(&[0, 1, ty::INTN, 4, 0]);
                put_ascii_param(out, decl);
                put_text_param(out, sql);
            }
            Call::ExecuteSql => {
                put_proc(out, PROC_EXECUTESQL);
                put_text_param(out, sql);
                if !decl.is_empty() {
                    put_ascii_param(out, decl);
                }
            }
        }
        out.extend_from_slice(params);
    }

    /// Runs a statement and reads its reply up to its first result.
    pub(crate) async fn run<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Tok> {
        self.ready().await?;
        if params.count() == 0 {
            self.write_batch(sql);
            self.send_req(PKT_SQL_BATCH).await?;
            return self.first().await;
        }
        self.decl.clear();
        self.pbuf.clear();
        params.encode(&mut self.decl, &mut self.pbuf)?;
        #[cfg(feature = "always-encrypted")]
        self.encrypt_params(sql).await?;
        if self.pending_begin {
            self.flush_begin().await?;
        }
        let mut retried = false;
        loop {
            let call = self.plan(sql, false)?;
            let (meta, pending, ran) = call.slots();
            self.rpc_start();
            Self::write_call(&mut self.io.wbuf, &call, sql, &self.decl, &self.pbuf);
            self.send_req(PKT_RPC).await?;
            (self.meta_slot, self.pending, self.ran) = (meta, pending, ran);
            let t = self.first().await?;
            if t == Tok::End && !retried && self.stale() {
                retried = true;
                continue;
            }
            return Ok(t);
        }
    }

    /// Seals the parameters that go to encrypted columns, as the server
    /// describes the statement (once per connection).
    #[cfg(feature = "always-encrypted")]
    pub(crate) async fn encrypt_params(&mut self, sql: &str) -> Result<()> {
        if self.pbuf.is_empty() || self.ae.as_ref().is_none_or(|a| a.describing) {
            return Ok(());
        }
        if !self.seal_described(sql)? {
            // Boxed: the description runs a statement of its own.
            Box::pin(self.describe_and_seal(sql)).await?;
        }
        Ok(())
    }

    /// Seals the parameters as a description already had says; `false`
    /// when the statement has not been described.
    #[cfg(feature = "always-encrypted")]
    fn seal_described(&mut self, sql: &str) -> Result<bool> {
        let Some(st) = self.ae.as_deref_mut() else { return Ok(true) };
        let decl = &self.decl;
        let Some(plan) = st.plans.iter().find(|p| &*p.sql == sql && *p.decl == **decl) else { return Ok(false) };
        if plan.params.iter().all(Option::is_none) {
            return Ok(true);
        }
        crate::ae::seal_params(&plan.params, &self.pbuf, &mut st.plain, &mut st.out, &mut st.gather)?;
        std::mem::swap(&mut self.pbuf, &mut st.out);
        Ok(true)
    }

    #[cfg(feature = "always-encrypted")]
    async fn describe_and_seal(&mut self, sql: &str) -> Result<()> {
        let plan = self.describe(sql).await?;
        let st = self.ae.as_mut().ok_or(Error::Closed)?;
        if st.plans.len() >= crate::ae::MAX_PLANS {
            st.plans.remove(0);
        }
        st.plans.push(plan);
        self.seal_described(sql).map(|_| ())
    }

    /// Asks the server which parameters of the statement go to encrypted
    /// columns, with which keys.
    #[cfg(feature = "always-encrypted")]
    async fn describe(&mut self, sql: &str) -> Result<crate::ae::Plan> {
        let decl = std::mem::take(&mut self.decl);
        let pbuf = std::mem::take(&mut self.pbuf);
        if let Some(st) = self.ae.as_mut() {
            st.describing = true;
        }
        let decl_str = String::from_utf8_lossy(&decl).into_owned();
        let r = self.describe_inner(sql, &decl_str).await;
        if let Some(st) = self.ae.as_mut() {
            st.describing = false;
        }
        self.decl = decl;
        self.pbuf = pbuf;
        let (ceks, params) = r?;
        let mut out = Vec::new();
        for (_ordinal, name, algorithm, enc_type, cek, norm) in params {
            // The ordinals are the server's own order; the names say which.
            let Some(i) = crate::ae::decl_index(&self.decl, &name) else {
                return Err(Error::Protocol("a parameter described that was not declared"));
            };
            if out.len() <= i {
                out.resize_with(i + 1, || None);
            }
            if enc_type == 0 {
                continue;
            }
            let Some(c) = ceks.iter().find(|c| c.0 == cek) else {
                return Err(Error::Protocol("a parameter encrypted with a key not described"));
            };
            let st = self.ae.as_mut().ok_or(Error::Closed)?;
            let id = crate::ae::CekId { db: c.1 as u32, id: c.2 as u32, version: c.3 as u32, md: c.4 };
            let key = st.keys.resolve(id, std::slice::from_ref(&c.5))?;
            let mut info = [0u8; 23];
            info[0] = algorithm as u8;
            info[1] = enc_type as u8;
            info[2..6].copy_from_slice(&(c.1 as u32).to_le_bytes());
            info[6..10].copy_from_slice(&(c.2 as u32).to_le_bytes());
            info[10..14].copy_from_slice(&(c.3 as u32).to_le_bytes());
            info[14..22].copy_from_slice(&c.4);
            info[22] = norm as u8;
            if let Some(slot) = out.get_mut(i) {
                *slot = Some(crate::ae::ParamCrypto { key, deterministic: enc_type == 1, cipher_info: info });
            }
        }
        Ok(crate::ae::Plan { sql: sql.into(), decl: self.decl.as_slice().into(), params: out })
    }

    #[cfg(feature = "always-encrypted")]
    #[allow(clippy::type_complexity)]
    async fn describe_inner(
        &mut self,
        sql: &str,
        decl: &str,
    ) -> Result<(Vec<(i32, i32, i32, i32, [u8; 8], crate::ae::CekValue)>, Vec<(i32, String, i32, i32, i32, i32)>)> {
        let mut ceks = Vec::new();
        let mut params = Vec::new();
        let mut rows = self.query("EXEC sp_describe_parameter_encryption @p1, @p2", &(sql, decl)).await?;
        while let Some(r) = rows.next().await? {
            let md: Vec<u8> = r.get(4)?;
            let mut m = [0u8; 8];
            m.copy_from_slice(md.get(..8).ok_or(Error::Protocol("a key metadata version not eight bytes"))?);
            ceks.push((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                m,
                crate::ae::CekValue { encrypted: r.get(5)?, store: r.get(6)?, path: r.get(7)?, algorithm: r.get(8)? },
            ));
        }
        if rows.next_result().await? {
            while let Some(r) = rows.next().await? {
                let small =
                    |i: usize| -> Result<i32> { r.get::<i32, _>(i).or_else(|_| r.get::<u8, _>(i).map(i32::from)) };
                params.push((r.get(0)?, r.get(1)?, small(2)?, small(3)?, r.get(4)?, small(5)?));
            }
        }
        rows.finish().await?;
        Ok((ceks, params))
    }

    /// Whether the reply failed because the server no longer knows the
    /// handle the statement ran on; if so it is let go, to be prepared again.
    fn stale(&mut self) -> bool {
        let Some(slot) = self.ran else { return false };
        if self.is_closed() || self.errs.as_ref().map(|e| e.number) != Some(crate::error::number::UNKNOWN_HANDLE) {
            return false;
        }
        self.cache.remove(slot);
        self.errs = None;
        true
    }

    /// Reads up to the first result, whose columns it reads, or the end.
    async fn first(&mut self) -> Result<Tok> {
        match self.advance().await? {
            Tok::Meta => {
                self.read_meta().await?;
                Ok(Tok::Meta)
            }
            Tok::Row(_) => Err(self.fatal(Error::Protocol("a row before its columns"))),
            t => Ok(t),
        }
    }

    /// The error the reply ended with, or the rows it affected.
    #[inline]
    pub(crate) fn reply_result(&mut self) -> Result<u64> {
        match self.errs.take() {
            Some(e) => Err(Error::Db(e)),
            None => Ok(self.affected),
        }
    }

    // ---- the token stream -------------------------------------------------

    /// Reads tokens up to the next one a result is made of, which it returns
    /// with its body unread, or to the end of the reply. It keeps the
    /// server's errors, counts what statements report, and applies the rest.
    #[inline]
    pub(crate) async fn advance(&mut self) -> Result<Tok> {
        // Most tokens of a result are rows already read from the socket:
        // those are taken here, with no future to build and drop for each.
        if !self.ended && !self.io.cancelled && self.io.r < self.io.w {
            if let Some(&t @ (TOK_ROW | TOK_NBCROW)) = self.io.buf.get(self.io.r) {
                self.io.mark = self.io.r;
                self.io.r += 1;
                return Ok(Tok::Row(t == TOK_NBCROW));
            }
        }
        match self.advance_inner().await {
            Ok(t) => Ok(t),
            Err(e) => Err(self.fatal(e)),
        }
    }

    async fn advance_inner(&mut self) -> Result<Tok> {
        while !self.ended && !self.io.cancelled {
            self.io.mark = self.io.r;
            let t = self.io.u8().await?;
            match t {
                TOK_ROW => return Ok(Tok::Row(false)),
                TOK_NBCROW => return Ok(Tok::Row(true)),
                TOK_COLMETADATA => return Ok(Tok::Meta),
                TOK_DONE | TOK_DONEPROC | TOK_DONEINPROC => {
                    if self.done_token(t).await? {
                        return Ok(Tok::CallEnd);
                    }
                }
                _ => self.other_token(t).await?,
            }
        }
        Ok(Tok::End)
    }

    /// Reads a DONE, DONEPROC or DONEINPROC, which ends the reply when it is
    /// the last thing in it. Returns whether it ends a call of a batch.
    async fn done_token(&mut self, t: u8) -> Result<bool> {
        let d = self.io.array::<12>().await?;
        let status = u16::from_le_bytes([d[0], d[1]]);
        let count = u64::from_le_bytes([d[4], d[5], d[6], d[7], d[8], d[9], d[10], d[11]]);
        if status & DONE_ATTN != 0 {
            self.end_reply();
            if std::mem::take(&mut self.io.owed_ack) {
                // A cancel token's ATTENTION, acknowledged in the reply.
                self.io.cancelled = true;
                return Err(Error::Cancelled);
            }
            return Ok(false);
        }
        // What the DONE of a SELECT counts is rows returned, not changed.
        if status & DONE_COUNT != 0 && t != TOK_DONEPROC && !self.in_result {
            self.affected = self.affected.saturating_add(count);
        }
        self.in_result = false;
        let call_end = self.call_ends && t == TOK_DONEPROC;
        if t != TOK_DONEINPROC && self.io.eom && self.io.r == self.io.w {
            self.end_reply();
            if self.io.owed_ack {
                return self.attended_end(status).await.map(|()| call_end);
            }
        }
        Ok(call_end)
    }

    /// Ends a reply a cancel token sent an ATTENTION for: reads the
    /// acknowledgement, which follows on its own, and fails with
    /// [`Error::Cancelled`] if the request ended in an error the server
    /// did not explain, which is how a cancelled one ends; one that ended
    /// before the ATTENTION reached the server keeps its result.
    #[cold]
    async fn attended_end(&mut self, status: u16) -> Result<()> {
        self.late_cancel().await?;
        if status & DONE_ERROR != 0 {
            self.io.cancelled = true;
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    /// Notes the end of the reply.
    fn end_reply(&mut self) {
        self.ended = true;
        self.io.end_reply();
        self.last_affected = self.affected;
        if std::mem::take(&mut self.sent_begin) && !self.began {
            // The batch the BEGIN went with failed to compile, and nothing
            // in it ran: the transaction is still to begin.
            self.pending_begin = true;
        }
        self.unpend();
    }

    /// Lets go of a statement `sp_prepexec` did not prepare.
    pub(crate) fn unpend(&mut self) {
        if let Some(slot) = self.pending.take() {
            self.cache.remove(slot);
        }
    }

    /// Whether the reply has been read to its end.
    pub(crate) fn ended(&self) -> bool {
        self.ended || self.io.cancelled
    }

    async fn other_token(&mut self, t: u8) -> Result<()> {
        match t {
            TOK_ERROR => self.error_token().await,
            TOK_ENVCHANGE => self.env_change().await,
            TOK_RETURN_VALUE => self.return_value().await,
            TOK_RETURN_STATUS => self.io.skip(4).await,
            TOK_LOGINACK => {
                let n = self.io.u16().await? as usize;
                let s = self.io.take(n).await?;
                if let Some(&[a, b, c, d]) = self.io.bytes(s, s + n).last_chunk::<4>() {
                    self.server_version = u32::from_be_bytes([a, b, c, d]);
                }
                Ok(())
            }
            #[cfg(feature = "gssapi")]
            TOK_SSPI if self.gss.is_some() => {
                let n = self.io.u16().await? as usize;
                let s = self.io.take(n).await?;
                self.sspi_in.clear();
                self.sspi_in.extend_from_slice(self.io.bytes(s, s + n));
                // The token is the whole message: the reply ends here.
                if self.io.eom && self.io.r == self.io.w {
                    self.end_reply();
                }
                Ok(())
            }
            TOK_INFO | TOK_ORDER | TOK_TABNAME | TOK_COLINFO | TOK_SSPI => {
                let n = self.io.u16().await? as usize;
                self.io.skip(n).await
            }
            TOK_FEDAUTH_INFO => {
                let n = self.io.u32().await? as usize;
                self.io.skip(n).await
            }
            TOK_FEATURE_EXT_ACK => loop {
                let id = self.io.u8().await?;
                if id == 0xff {
                    return Ok(());
                }
                let n = self.io.u32().await? as usize;
                #[cfg(feature = "always-encrypted")]
                if id == 0x04 && n >= 1 {
                    let v = self.io.u8().await?;
                    if let Some(a) = self.ae.as_mut() {
                        a.acked = v >= 1;
                    }
                    self.io.skip(n - 1).await?;
                    continue;
                }
                self.io.skip(n).await?;
            },
            TOK_ALT_METADATA | TOK_ALT_ROW => Err(Error::Protocol("COMPUTE results are not supported")),
            _ => Err(Error::Protocol("an unknown token")),
        }
    }

    /// Reads an ERROR token into the reply's errors.
    #[cold]
    async fn error_token(&mut self) -> Result<()> {
        let _len = self.io.u16().await?;
        let h = self.io.array::<6>().await?;
        let mut e = DbError {
            number: i32::from_le_bytes([h[0], h[1], h[2], h[3]]),
            state: h[4],
            class: h[5],
            ..Default::default()
        };
        self.io.us_varchar(&mut e.message).await?;
        self.io.b_varchar(&mut e.server).await?;
        self.io.b_varchar(&mut e.procedure).await?;
        e.line = self.io.u32().await? as i32;
        match &mut self.errs {
            Some(first) => first.more.push(e),
            None => self.errs = Some(Box::new(e)),
        }
        Ok(())
    }

    /// Applies an ENVCHANGE: the database, the packet size and the
    /// transaction descriptor are what the connection keeps.
    async fn env_change(&mut self) -> Result<()> {
        let n = self.io.u16().await? as usize;
        let s = self.io.take(n).await?;
        let b = self.io.bytes(s, s + n);
        let Some((&kind, rest)) = b.split_first() else {
            return Err(Error::Protocol("an empty ENVCHANGE"));
        };
        let new = rest.split_first().and_then(|(&k, v)| v.get(..2 * k as usize));
        match kind {
            ENV_DATABASE => {
                if let Some(v) = new {
                    let name = utf16_string(v);
                    if name != self.database {
                        self.database = name;
                    }
                }
            }
            ENV_PACKET_SIZE => {
                let size: Option<usize> = new.and_then(|v| {
                    v.chunks_exact(2).try_fold(0usize, |n, c| match c {
                        &[d @ b'0'..=b'9', 0] => Some(n.saturating_mul(10).saturating_add((d - b'0') as usize)),
                        _ => None,
                    })
                });
                if let Some(size) = size.filter(|s| (512..=32767).contains(s)) {
                    self.io.packet_size = size;
                }
            }
            ENV_BEGIN_TRAN => {
                if let Some(&[8, a, b, c, d, e, f, g, h, ..]) = rest.get(..9) {
                    self.tx = [a, b, c, d, e, f, g, h];
                    self.began = true;
                }
            }
            ENV_ROUTING => {
                // Length, protocol (0, TCP), port, then the server's name
                // as a US_VARCHAR.
                if let Some(&[_, _, 0, p0, p1, c0, c1]) = rest.get(..7) {
                    let chars = usize::from(u16::from_le_bytes([c0, c1]));
                    let name = rest.get(7..7 + 2 * chars).map(utf16_string).unwrap_or_default();
                    let port = u16::from_le_bytes([p0, p1]);
                    if name.is_empty() || port == 0 {
                        return Err(Error::Protocol("a routing ENVCHANGE without a server"));
                    }
                    self.route = Some((name, port));
                } else {
                    return Err(Error::Protocol("a routing ENVCHANGE this client cannot follow"));
                }
            }
            ENV_COMMIT_TRAN => self.tx = [0; 8],
            ENV_ROLLBACK_TRAN | ENV_DEFECT_TRAN => {
                self.tx = [0; 8];
                // Rolled back under an open transaction, not by it: what
                // runs next would run outside it, and a commit keep only that.
                if self.tx_depth > 0 {
                    self.aborted = true;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Reads a RETURNVALUE: an output parameter, of which the driver asks
    /// for one, a statement's handle from `sp_prepexec`.
    async fn return_value(&mut self) -> Result<()> {
        let ordinal = self.io.u16().await?;
        self.io.skip_b_varchar().await?;
        self.io.skip(1 + 4).await?; // status, user type
        let _flags = self.io.u16().await?;
        let info = read_type_info(&mut self.io).await?;
        #[cfg(feature = "always-encrypted")]
        if _flags & 0x0800 != 0 && self.ae.is_some() {
            // An encrypted OUTPUT value: its metadata, then the value,
            // which is let go.
            read_crypto(&mut self.io, &[]).await?;
        }
        self.io.mark = self.io.r;
        self.arena.clear();
        let span = read_value(&mut self.io, &info, &mut self.arena, self.max_value).await?;
        if ordinal == 0 && info.ty == ty::INTN && span.loc == Loc::Buf && span.len == 4 {
            let at = self.io.mark + span.start as usize;
            if let (Some(&[a, b, c, d]), Some(slot)) = (self.io.bytes(at, at + 4).first_chunk::<4>(), self.pending) {
                self.cache.info_mut(slot)?.handle = i32::from_le_bytes([a, b, c, d]);
                self.pending = None;
            }
        }
        Ok(())
    }

    /// Reads a COLMETADATA into the columns of the statement whose first
    /// result it is, or the connection's own, reusing them when it is the
    /// same byte for byte as the last time.
    pub(crate) async fn read_meta(&mut self) -> Result<()> {
        let src = match self.meta_slot.take() {
            Some(slot) => Source::Stmt(slot),
            None => Source::Last,
        };
        self.in_result = true;
        self.src = Some(src);
        #[cfg(feature = "always-encrypted")]
        let Core { io, cache, last_cols, last_n, last_meta, ae, .. } = self;
        #[cfg(not(feature = "always-encrypted"))]
        let Core { io, cache, last_cols, last_n, last_meta, .. } = self;
        let (known, cols) = match src {
            Source::Last => (last_meta, last_cols),
            Source::Stmt(slot) => {
                let info = cache.info_mut(slot)?;
                (&mut info.meta, &mut info.columns)
            }
        };
        if !known.is_empty() && peek_eq(io, known.as_slice()).await? {
            io.r += known.len();
        } else {
            let start = io.r - io.mark;
            #[cfg(feature = "always-encrypted")]
            let n = parse_columns(io, cols, ae.as_deref_mut().map(|a| &mut a.keys)).await?;
            #[cfg(not(feature = "always-encrypted"))]
            let n = parse_columns(io, cols).await?;
            match src {
                Source::Last => *last_n = n,
                Source::Stmt(_) => cols.truncate(n),
            }
            known.clear();
            #[cfg(feature = "always-encrypted")]
            let keep = !cols.iter().take(n).any(|c| c.crypto.as_ref().is_some_and(|c| c.key.is_err()));
            #[cfg(not(feature = "always-encrypted"))]
            let keep = true;
            // Columns whose key could not be had are read again next time,
            // the key asked for again.
            if keep {
                known.extend_from_slice(io.bytes(io.mark + start, io.r));
            }
        }
        #[cfg(feature = "always-encrypted")]
        {
            self.encrypted = self.ae.is_some() && self.columns().iter().any(|c| c.crypto.is_some());
        }
        Ok(())
    }

    /// The columns of the result being read.
    #[inline]
    pub(crate) fn columns(&self) -> &[Column] {
        match self.src {
            None => &[],
            Some(Source::Last) => self.last_cols.get(..self.last_n).unwrap_or_default(),
            Some(Source::Stmt(slot)) => self.cache.info(slot).map_or(&[], |i| &i.columns),
        }
    }

    /// Reads a row's values, converting text to UTF-8.
    #[inline]
    pub(crate) async fn read_row(&mut self, nbc: bool, convert: bool) -> Result<()> {
        #[cfg(feature = "always-encrypted")]
        let encrypted = self.encrypted;
        let Core { io, cache, last_cols, last_n, spans, arena, text, src, max_value, .. } = self;
        let cols: &[Column] = match *src {
            None => return Err(Error::Protocol("a row before its columns")),
            Some(Source::Last) => last_cols.get(..*last_n).unwrap_or_default(),
            Some(Source::Stmt(slot)) => &cache.info(slot)?.columns,
        };
        arena.clear();
        text.clear();
        split_row(io, cols, nbc, spans, arena, *max_value).await?;
        #[cfg(feature = "always-encrypted")]
        if encrypted && convert {
            decrypt_row(io.bytes(io.mark, io.w), arena, spans, cols)?;
        }
        if convert {
            to_utf8(io.bytes(io.mark, io.w), arena, text, spans, cols)?;
        }
        Ok(())
    }

    /// The row just read.
    #[inline]
    pub(crate) fn row(&self) -> Row<'_> {
        Row {
            buf: self.io.bytes(self.io.mark, self.io.w),
            arena: &self.arena,
            text: &self.text,
            spans: &self.spans,
            columns: self.columns(),
        }
    }

    /// Reads the rest of the reply, dropping rows.
    pub(crate) async fn drain(&mut self) -> Result<()> {
        loop {
            match self.advance().await? {
                Tok::Meta => self.read_meta().await?,
                Tok::Row(nbc) => {
                    if let Err(e) = self.read_row(nbc, false).await {
                        return Err(self.fatal(e));
                    }
                }
                Tok::CallEnd => {}
                Tok::End => return Ok(()),
            }
        }
    }

    /// Runs a SQL batch to its end, for the driver's own statements.
    pub(crate) async fn simple(&mut self, sql: &str) -> Result<u64> {
        self.check().await?;
        self.batch_sql(sql).await
    }

    /// Runs a SQL batch to its end, with nothing checked first.
    pub(crate) async fn batch_sql(&mut self, sql: &str) -> Result<u64> {
        self.write_batch(sql);
        self.send_req(PKT_SQL_BATCH).await?;
        self.drain().await?;
        self.reply_result()
    }

    // ---- what the public API runs -----------------------------------------

    pub(crate) async fn execute<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<u64> {
        self.run(sql, params).await?;
        self.drain().await?;
        self.reply_result()
    }

    pub(crate) async fn query<P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<RawRows<'_, S>> {
        let t = self.run(sql, params).await?;
        if t == Tok::End {
            self.reply_result()?;
        }
        Ok(RawRows { done: t == Tok::End, more: false, count: 0, conn: self })
    }

    pub(crate) async fn query_opt<T: FromRow, P: Params + ?Sized>(
        &mut self,
        sql: &str,
        params: &P,
    ) -> Result<Option<T>> {
        let mut rows = self.query(sql, params).await?;
        let first = match rows.next().await? {
            Some(row) => Some(T::from_row(&row)),
            None => {
                rows.finish_reply().await?;
                return Ok(None);
            }
        };
        let more = rows.next().await?.is_some();
        rows.finish_reply().await?;
        if more {
            return Err(Error::TooManyRows);
        }
        first.transpose()
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, sql: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut rows = self.query(sql, params).await?;
        let mut n = 0;
        let mut user_err = None;
        while let Some(row) = rows.next().await? {
            if user_err.is_none() {
                match f(&row) {
                    Ok(()) => n += 1,
                    Err(e) => user_err = Some(e),
                }
            }
        }
        rows.finish_reply().await?;
        user_err.map_or(Ok(n), Err)
    }

    pub(crate) async fn query_all<T: FromRow, P: Params + ?Sized>(&mut self, sql: &str, params: &P) -> Result<Vec<T>> {
        let mut out = Vec::new();
        let mut rows = self.query(sql, params).await?;
        let mut err = None;
        while let Some(row) = rows.next().await? {
            if err.is_none() {
                match T::from_row(&row) {
                    Ok(v) => out.push(v),
                    Err(e) => err = Some(e),
                }
            }
        }
        rows.finish_reply().await?;
        err.map_or(Ok(out), Err)
    }

    pub(crate) fn clear_statement_cache(&mut self) {
        self.cache.drain_handles(&mut self.unprep);
    }

    /// Makes a round trip: an empty SQL batch.
    pub(crate) async fn ping(&mut self) -> Result<()> {
        self.simple("").await.map(drop)
    }

    /// Has the next request reset the session first, as a fresh login
    /// would leave it, with no round trip of its own.
    pub(crate) async fn reset(&mut self) -> Result<()> {
        self.check().await?;
        self.io.reset = true;
        // The reset releases every prepared statement and the transaction.
        self.cache.clear();
        self.unprep.clear();
        self.pending_begin = false;
        self.aborted = false;
        self.tx = [0; 8];
        self.simple("").await.map(drop)
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        self.broken = true;
        self.io.stream.shutdown();
        Ok(())
    }

    /// Ends the session without waiting: what `Drop` can do.
    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.io.stream.shutdown();
    }
}

/// Whether the next bytes of the reply are `known`, reading packets for them.
async fn peek_eq<S: Transport>(io: &mut Io<S>, known: &[u8]) -> Result<bool> {
    while io.avail() < known.len() {
        if io.eom {
            return Ok(false);
        }
        io.read_packet().await?;
    }
    Ok(io.bytes(io.r, io.r + known.len()) == known)
}

/// Reads a COLMETADATA's columns into `cols`, reusing the entries there.
async fn parse_columns<S: Transport>(
    io: &mut Io<S>,
    cols: &mut Vec<Column>,
    #[cfg(feature = "always-encrypted")] keys: Option<&mut crate::ae::Keys>,
) -> Result<usize> {
    let n = io.u16().await?;
    if n == 0xffff {
        return Ok(0);
    }
    // With Always Encrypted, the keys the columns are encrypted with.
    #[cfg(feature = "always-encrypted")]
    let ceks = match keys {
        Some(k) => Some(read_cek_table(io, k).await?),
        None => None,
    };
    let n = n as usize;
    if cols.len() < n {
        cols.resize_with(n, Column::default);
    }
    for col in cols.iter_mut().take(n) {
        col.user_type = io.u32().await?;
        col.flags = io.u16().await?;
        col.info = read_type_info(io).await?;
        #[cfg(feature = "always-encrypted")]
        {
            col.crypto = match &ceks {
                Some(ceks) if col.flags & 0x0800 != 0 => Some(read_crypto(io, ceks).await?),
                _ => None,
            };
        }
        io.b_varchar(&mut col.name).await?;
    }
    Ok(n)
}

/// The table of column encryption keys a COLMETADATA starts with, each
/// unwrapped (once per connection).
#[cfg(feature = "always-encrypted")]
async fn read_cek_table<S: Transport>(io: &mut Io<S>, keys: &mut crate::ae::Keys) -> Result<Vec<crate::ae::KeyOrWhy>> {
    use crate::ae::{CekId, CekValue};
    let n = io.u16().await? as usize;
    let mut out = Vec::with_capacity(n.min(64));
    for _ in 0..n {
        let db = io.u32().await?;
        let id = io.u32().await?;
        let version = io.u32().await?;
        let md = io.array::<8>().await?;
        let count = io.u8().await? as usize;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            let len = io.u16().await? as usize;
            let s = io.take(len).await?;
            let encrypted = io.bytes(s, s + len).to_vec();
            let mut store = String::new();
            io.b_varchar(&mut store).await?;
            let mut path = String::new();
            io.us_varchar(&mut path).await?;
            let mut algorithm = String::new();
            io.b_varchar(&mut algorithm).await?;
            values.push(CekValue { encrypted, store, path, algorithm });
        }
        // A key that cannot be had fails the values read with it, not the
        // columns: the reply is still read to its end.
        out.push(keys.resolve(CekId { db, id, version, md }, &values).map_err(|e| match e {
            Error::Encryption(m) => m,
            e => e.to_string().into(),
        }));
    }
    Ok(out)
}

/// A column's CryptoMetadata: its key, the plaintext's type, and how it
/// is encrypted.
#[cfg(feature = "always-encrypted")]
async fn read_crypto<S: Transport>(io: &mut Io<S>, ceks: &[crate::ae::KeyOrWhy]) -> Result<crate::ae::Crypto> {
    let ordinal = if ceks.is_empty() { None } else { Some(io.u16().await? as usize) };
    let _user_type = io.u32().await?;
    let base = read_type_info(io).await?;
    let algorithm = io.u8().await?;
    if algorithm == 0 {
        io.skip_b_varchar().await?;
    }
    let enc_type = io.u8().await?;
    let _norm = io.u8().await?;
    let key = match ordinal {
        Some(i) => ceks.get(i).cloned().ok_or(Error::Protocol("a column encrypted with a key not listed"))?,
        // An OUTPUT value's: never decrypted.
        None => Err("an output value's key".into()),
    };
    let key = if algorithm != 2 {
        Err("a column encrypted with an algorithm other than AEAD_AES_256_CBC_HMAC_SHA256".into())
    } else {
        key
    };
    Ok(crate::ae::Crypto { base, key, deterministic: enc_type == 1 })
}

/// Decrypts a row's encrypted values into the arena, each then read as its
/// column's own type.
#[cfg(feature = "always-encrypted")]
fn decrypt_row(buf: &[u8], arena: &mut Vec<u8>, spans: &mut [Span], cols: &[Column]) -> Result<()> {
    for (span, col) in spans.iter_mut().zip(cols) {
        let Some(c) = &col.crypto else { continue };
        if span.loc == Loc::Null {
            continue;
        }
        let (s, e) = (span.start as usize, span.start as usize + span.len as usize);
        let at = arena.len();
        match span.loc {
            Loc::Arena if e <= at => arena.extend_from_within(s..e),
            _ => arena.extend_from_slice(buf.get(s..e).ok_or_else(|| Error::Protocol("a value outside its row"))?),
        }
        let key = c.key.as_ref().map_err(|m| Error::Encryption(m.clone()))?;
        crate::ae::open(key, arena, at)?;
        crate::ae::denormalize(&c.base, arena, at)?;
        let start = u32::try_from(at).map_err(|_| too_large())?;
        *span = Span { start, len: (arena.len() - at) as u32, loc: Loc::Arena, ty: Some(c.base) };
    }
    Ok(())
}

/// Reads a TYPE_INFO.
pub(crate) async fn read_type_info<S: Transport>(io: &mut Io<S>) -> Result<TypeInfo> {
    let code = io.u8().await?;
    let mut t = TypeInfo { ty: code, ..Default::default() };
    match code {
        ty::NULL => {}
        ty::INT1 | ty::BIT => t.size = 1,
        ty::INT2 => t.size = 2,
        ty::INT4 | ty::DATETIM4 | ty::FLT4 | ty::MONEY4 => t.size = 4,
        ty::MONEY | ty::DATETIME | ty::FLT8 | ty::INT8 => t.size = 8,
        ty::GUID | ty::INTN | ty::BITN | ty::FLTN | ty::MONEYN | ty::DATETIMEN => t.size = io.u8().await? as u32,
        ty::DECIMALN | ty::NUMERICN | ty::DECIMAL | ty::NUMERIC => {
            let [size, precision, scale] = io.array::<3>().await?;
            (t.size, t.precision, t.scale) = (size as u32, precision, scale);
        }
        ty::DATEN => t.size = 3,
        ty::TIMEN | ty::DATETIME2N | ty::DATETIMEOFFSETN => t.scale = io.u8().await?,
        ty::BIGVARBINARY | ty::BIGBINARY | ty::BIGVARCHAR | ty::BIGCHAR | ty::NVARCHAR | ty::NCHAR => {
            let n = io.u16().await?;
            t.size = n as u32;
            t.plp = n == 0xffff;
            if matches!(code, ty::BIGVARCHAR | ty::BIGCHAR | ty::NVARCHAR | ty::NCHAR) {
                t.collation = Collation(io.array::<5>().await?);
            }
        }
        ty::TEXT | ty::NTEXT | ty::IMAGE => {
            t.size = io.u32().await?;
            t.text = true;
            if code != ty::IMAGE {
                t.collation = Collation(io.array::<5>().await?);
            }
            // The table's name, in parts.
            let parts = io.u8().await?;
            for _ in 0..parts {
                io.skip_us_varchar().await?;
            }
        }
        ty::XML => {
            t.plp = true;
            if io.u8().await? != 0 {
                io.skip_b_varchar().await?;
                io.skip_b_varchar().await?;
                io.skip_us_varchar().await?;
            }
        }
        ty::UDT => {
            t.plp = true;
            io.skip(2).await?;
            for _ in 0..2 {
                io.skip_b_varchar().await?;
            }
            let n = 2 * io.u8().await? as usize;
            let s = io.take(n).await?;
            t.udt = crate::spatial::udt_kind(io.bytes(s, s + n));
            io.skip_us_varchar().await?;
        }
        ty::VARIANT => t.size = io.u32().await?,
        _ => return Err(Error::Protocol("an unknown data type")),
    }
    t.set_kind();
    Ok(t)
}

#[cold]
fn too_large() -> Error {
    Error::Protocol("a value larger than max_value_size")
}

/// The width of a type whose values have no length prefix, or `None`.
#[inline(always)]
fn fixed_len(t: &TypeInfo) -> Option<usize> {
    match t.ty {
        ty::INT1
        | ty::BIT
        | ty::INT2
        | ty::INT4
        | ty::INT8
        | ty::FLT4
        | ty::FLT8
        | ty::MONEY
        | ty::MONEY4
        | ty::DATETIME
        | ty::DATETIM4 => Some(t.size as usize),
        _ => None,
    }
}

/// The bytes of a value's length prefix, for a type that has one and is
/// neither PLP nor text: two for the `BIG`/`N` types, four for a variant,
/// one for the rest.
#[inline(always)]
fn prefix_len(t: &TypeInfo) -> usize {
    match t.ty {
        ty::BIGVARBINARY | ty::BIGBINARY | ty::BIGVARCHAR | ty::BIGCHAR | ty::NVARCHAR | ty::NCHAR => 2,
        ty::VARIANT => 4,
        _ => 1,
    }
}

/// A span of the read buffer, from the row's start.
#[inline(always)]
fn buf_span(io_r: usize, mark: usize, n: usize) -> Result<Span> {
    let start = u32::try_from(io_r - mark).map_err(|_| too_large())?;
    Ok(Span { start, len: n as u32, loc: Loc::Buf, ty: None })
}

/// Reads one value of type `t` off the reply.
pub(crate) async fn read_value<S: Transport>(
    io: &mut Io<S>,
    t: &TypeInfo,
    arena: &mut Vec<u8>,
    max: usize,
) -> Result<Span> {
    if t.plp {
        return read_plp(io, arena, max).await;
    }
    let n = if t.text {
        let ptr = io.u8().await? as usize;
        if ptr == 0 {
            return Ok(Span::default());
        }
        io.skip(ptr + 8).await?;
        io.u32().await? as usize
    } else if let Some(n) = fixed_len(t) {
        n
    } else if t.ty == ty::NULL {
        return Ok(Span::default());
    } else {
        match prefix_len(t) {
            2 => match io.u16().await? {
                0xffff => return Ok(Span::default()),
                n => n as usize,
            },
            4 => match io.u32().await? {
                0 => return Ok(Span::default()),
                n => n as usize,
            },
            _ => match io.u8().await? {
                0 => return Ok(Span::default()),
                n => n as usize,
            },
        }
    };
    if n > max {
        return Err(too_large());
    }
    io.fill(n).await?;
    let span = buf_span(io.r, io.mark, n)?;
    io.r += n;
    Ok(span)
}

/// Reads a value sent in chunks into the arena.
async fn read_plp<S: Transport>(io: &mut Io<S>, arena: &mut Vec<u8>, max: usize) -> Result<Span> {
    let total = io.u64().await?;
    if total == PLP_NULL {
        return Ok(Span::default());
    }
    if total != PLP_UNKNOWN && total > max as u64 {
        return Err(too_large());
    }
    let start = arena.len();
    loop {
        let mut n = io.u32().await? as usize;
        if n == 0 {
            break;
        }
        if arena.len() - start + n > max {
            return Err(too_large());
        }
        // Copied as it arrives, so the read buffer never grows to a value's size.
        while n > 0 {
            if io.avail() == 0 {
                io.fill(1).await?;
            }
            let k = n.min(io.avail());
            arena.extend_from_slice(io.bytes(io.r, io.r + k));
            io.r += k;
            n -= k;
        }
    }
    let start32 = u32::try_from(start).map_err(|_| too_large())?;
    let len = u32::try_from(arena.len() - start).map_err(|_| too_large())?;
    Ok(Span { start: start32, len, loc: Loc::Arena, ty: None })
}

/// Splits a row into spans: in place when it is whole in the read buffer,
/// which most rows are, value by value off the socket otherwise.
#[inline]
async fn split_row<S: Transport>(
    io: &mut Io<S>,
    cols: &[Column],
    nbc: bool,
    spans: &mut Vec<Span>,
    arena: &mut Vec<u8>,
    max: usize,
) -> Result<()> {
    spans.clear();
    spans.resize(cols.len(), Span::default());
    if let Some(p) = split_in_place(io.bytes(io.mark, io.w), io.r - io.mark, cols, nbc, spans, max) {
        io.r = io.mark + p;
        return Ok(());
    }
    // The NULL bitmap, from the row's start.
    let nulls = if nbc {
        let n = cols.len().div_ceil(8);
        let s = io.take(n).await?;
        Some(s - io.mark)
    } else {
        None
    };
    for (i, (col, span)) in cols.iter().zip(spans.iter_mut()).enumerate() {
        if let Some(at) = nulls {
            let byte = io.bytes(io.mark + at + i / 8, io.mark + at + i / 8 + 1).first().copied().unwrap_or(0);
            if byte & (1 << (i % 8)) != 0 {
                *span = Span::default();
                continue;
            }
        }
        *span = read_value(io, &col.info, arena, max).await?;
    }
    Ok(())
}

/// Splits a row whole in `buf` (from the row's start; the row's body from
/// `p`) in one pass. `None`, having taken nothing, for a row that runs past
/// what has arrived, has a value sent in chunks or with a text pointer, or
/// one too large: the long way reads it, and says what was wrong.
#[inline]
fn split_in_place(
    buf: &[u8],
    mut p: usize,
    cols: &[Column],
    nbc: bool,
    spans: &mut [Span],
    max: usize,
) -> Option<usize> {
    let nulls = if nbc {
        let n = cols.len().div_ceil(8);
        let b = buf.get(p..p + n)?;
        p += n;
        Some(b)
    } else {
        None
    };
    for (i, (col, span)) in cols.iter().zip(spans.iter_mut()).enumerate() {
        if let Some(b) = nulls {
            if b.get(i / 8).copied().unwrap_or(0) & (1 << (i % 8)) != 0 {
                *span = Span::default();
                continue;
            }
        }
        let t = &col.info;
        if t.plp || t.text {
            return None;
        }
        let n = match fixed_len(t) {
            Some(n) => n,
            None if t.ty == ty::NULL => {
                *span = Span::default();
                continue;
            }
            None => {
                let (n, w) = match prefix_len(t) {
                    2 => match *buf.get(p..p + 2)? {
                        [0xff, 0xff] => (usize::MAX, 2),
                        [a, b] => (u16::from_le_bytes([a, b]) as usize, 2),
                        _ => return None,
                    },
                    4 => match *buf.get(p..p + 4)? {
                        [a, b, c, d] => match u32::from_le_bytes([a, b, c, d]) {
                            0 => (usize::MAX, 4),
                            n => (n as usize, 4),
                        },
                        _ => return None,
                    },
                    _ => match *buf.get(p)? {
                        0 => (usize::MAX, 1),
                        n => (n as usize, 1),
                    },
                };
                p += w;
                if n == usize::MAX {
                    *span = Span::default();
                    continue;
                }
                n
            }
        };
        if n > max || n > buf.len().saturating_sub(p) {
            return None;
        }
        *span = Span { start: u32::try_from(p).ok()?, len: n as u32, loc: Loc::Buf, ty: None };
        p += n;
    }
    Some(p)
}

/// Converts a row's text values to UTF-8 into `text`, and reads the base
/// type of its `sql_variant` values.
#[inline]
fn to_utf8(buf: &[u8], arena: &[u8], text: &mut Vec<u8>, spans: &mut [Span], cols: &[Column]) -> Result<()> {
    for (span, col) in spans.iter_mut().zip(cols) {
        if span.loc == Loc::Null {
            continue;
        }
        // The kind alone, read in place: copying the whole `TypeInfo` for every
        // value costs more than the conversion of a short string.
        let mut kind = span.ty.as_ref().unwrap_or(&col.info).kind;
        if !matches!(kind, Kind::NChar | Kind::Char | Kind::Variant) {
            continue;
        }
        let (s, e) = (span.start as usize, span.start as usize + span.len as usize);
        let src = match span.loc {
            Loc::Arena => arena.get(s..e),
            _ => buf.get(s..e),
        }
        .ok_or_else(|| Error::Protocol("a value outside its row"))?;
        let mut v = src;
        if kind == Kind::Variant {
            let (base, data) = TypeInfo::variant(src).ok_or_else(|| Error::Protocol("an invalid sql_variant"))?;
            span.start += (src.len() - data.len()) as u32;
            span.len = data.len() as u32;
            span.ty = Some(base);
            kind = base.kind;
            v = data;
        }
        match kind {
            Kind::NChar => {
                let at = text.len();
                utf16_to_utf8(v, text);
                *span = Span { start: at as u32, len: (text.len() - at) as u32, loc: Loc::Text, ty: span.ty };
            }
            Kind::Char => {
                let info = span.ty.unwrap_or(col.info);
                let at = text.len();
                match char_to_utf8(v, info.collation, text) {
                    Ok(false) => {}
                    Ok(true) => {
                        *span = Span { start: at as u32, len: (text.len() - at) as u32, loc: Loc::Text, ty: span.ty }
                    }
                    Err(()) => span.ty = Some(undecodable(&info)),
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The rows of a result over any transport, read as they are asked for.
pub(crate) struct RawRows<'c, S> {
    pub(crate) conn: &'c mut Core<S>,
    /// The result's rows are all read.
    pub(crate) done: bool,
    /// Another result follows, its columns read.
    more: bool,
    count: u64,
}

impl<'c, S: Connect> RawRows<'c, S> {
    #[inline]
    pub(crate) async fn next(&mut self) -> Result<Option<Row<'_>>> {
        if self.done {
            return Ok(None);
        }
        let t = match self.conn.advance().await {
            Ok(t) => t,
            Err(e) => {
                self.done = true;
                return Err(e);
            }
        };
        match t {
            Tok::Row(nbc) => {
                if let Err(e) = self.conn.read_row(nbc, true).await {
                    self.done = true;
                    if !e.is_fatal() {
                        // The row was read whole: the rest of the reply is
                        // read before the next request.
                        self.more = false;
                        self.conn.owed_rest = true;
                    }
                    return Err(self.conn.fatal(e));
                }
                self.count += 1;
                Ok(Some(self.conn.row()))
            }
            Tok::Meta => {
                self.done = true;
                self.more = true;
                self.conn.read_meta().await?;
                Ok(None)
            }
            Tok::CallEnd | Tok::End => {
                self.done = true;
                self.conn.reply_result().map(|_| None)
            }
        }
    }

    pub(crate) fn columns(&self) -> &[Column] {
        self.conn.columns()
    }

    /// Moves to the next result, skipping what is left of this one; `false`
    /// when there are no more.
    pub(crate) async fn next_result(&mut self) -> Result<bool> {
        while self.next().await?.is_some() {}
        if std::mem::take(&mut self.more) {
            self.done = false;
            self.count = 0;
            return Ok(true);
        }
        Ok(false)
    }

    /// Reads to the end of this result, returning how many rows it had.
    pub(crate) async fn finish(&mut self) -> Result<u64> {
        while self.next().await?.is_some() {}
        let n = self.count;
        self.finish_reply().await?;
        Ok(n)
    }

    /// Reads the rest of the reply, every result after this one included,
    /// returning the first error.
    pub(crate) async fn finish_reply(&mut self) -> Result<()> {
        let mut first = None;
        loop {
            match self.next_result().await {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    let fatal = e.is_fatal();
                    first.get_or_insert(e);
                    if fatal || self.conn.ended() {
                        break;
                    }
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// Reads the rest, ignoring errors other than the connection's own.
    pub(crate) async fn drain(&mut self) {
        let _ = self.finish_reply().await;
    }

    /// What dropping unread rows does without waiting: the rest of the
    /// reply is read before the connection's next request.
    #[cfg_attr(not(feature = "kinetio"), allow(dead_code))]
    pub(crate) fn abandon(&mut self) {
        if !self.conn.ended() && !self.conn.is_closed() {
            self.done = true;
            self.more = false;
            self.conn.owed_rest = true;
        }
    }
}
