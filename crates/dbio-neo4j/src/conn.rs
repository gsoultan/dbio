//! The connection core: Bolt, written once over any transport.

use crate::config::{Config, MAX_MESSAGE, Tls};
use crate::error::{DbError, Error, Result};
use crate::info::{self as info, Notification, Plan, RoutingTable};
use crate::io::{self, Io};
use crate::packstream::{Map, Reader, Value, Writer};
use crate::row::{Columns, FromRow, Params, Row};
use crate::types::{FromBolt, ToBolt};
use dbio_core::connect::Connect;
use std::time::Duration;

// Requests.
const HELLO: u8 = 0x01;
const GOODBYE: u8 = 0x02;
const RESET: u8 = 0x0F;
const RUN: u8 = 0x10;
const BEGIN: u8 = 0x11;
const COMMIT: u8 = 0x12;
const ROLLBACK: u8 = 0x13;
const DISCARD: u8 = 0x2F;
const PULL: u8 = 0x3F;
const LOGON: u8 = 0x6A;
const LOGOFF: u8 = 0x6B;
const ROUTE: u8 = 0x66;
// Replies.
const SUCCESS: u8 = 0x70;
const RECORD: u8 = 0x71;
const IGNORED: u8 = 0x7E;
const FAILURE: u8 = 0x7F;

/// A transaction's settings, and an auto-commit query's.
#[derive(Clone, Copy, Default)]
pub struct TxConfig<'a> {
    /// The database, in place of the connection's.
    pub database: Option<&'a str>,
    /// Bookmarks of transactions this one must see the writes of.
    pub bookmarks: &'a [&'a str],
    /// Read-only: a cluster can serve it from a follower.
    pub read_only: bool,
    /// How long the server lets it run.
    pub timeout: Option<Duration>,
    /// Metadata attached to it, a map, as `dbms.listTransactions` shows it.
    pub metadata: Option<&'a dyn ToBolt>,
    /// The user to run it as.
    pub impersonate: Option<&'a str>,
}

impl std::fmt::Debug for TxConfig<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxConfig")
            .field("database", &self.database)
            .field("bookmarks", &self.bookmarks)
            .field("read_only", &self.read_only)
            .field("timeout", &self.timeout)
            .field("metadata", &self.metadata.is_some())
            .field("impersonate", &self.impersonate)
            .finish()
    }
}

/// What a query did, from the summary that ends its records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    /// `r` read, `w` write, `rw` both, `s` schema; `None` if not said.
    pub query_type: Option<QueryType>,
    /// Nodes created.
    pub nodes_created: i64,
    /// Nodes deleted.
    pub nodes_deleted: i64,
    /// Relationships created.
    pub relationships_created: i64,
    /// Relationships deleted.
    pub relationships_deleted: i64,
    /// Properties set.
    pub properties_set: i64,
    /// Labels added.
    pub labels_added: i64,
    /// Labels removed.
    pub labels_removed: i64,
    /// Indexes added.
    pub indexes_added: i64,
    /// Indexes removed.
    pub indexes_removed: i64,
    /// Constraints added.
    pub constraints_added: i64,
    /// Constraints removed.
    pub constraints_removed: i64,
    /// Updates to the system database.
    pub system_updates: i64,
    /// Milliseconds until the first record was available.
    pub available_after_ms: i64,
    /// Milliseconds until the last record was consumed.
    pub consumed_after_ms: i64,
}

impl Summary {
    /// Whether the query changed anything.
    pub fn contains_updates(&self) -> bool {
        self.nodes_created
            + self.nodes_deleted
            + self.relationships_created
            + self.relationships_deleted
            + self.properties_set
            + self.labels_added
            + self.labels_removed
            + self.indexes_added
            + self.indexes_removed
            + self.constraints_added
            + self.constraints_removed
            > 0
    }
}

/// The kind of a query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryType {
    /// Read only.
    Read,
    /// Write only.
    Write,
    /// Read and write.
    ReadWrite,
    /// Schema.
    Schema,
}

/// The transaction on the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tx {
    None,
    /// BEGIN is in `wbuf`, from `at`, not yet sent: it goes out with the
    /// first query, so a transaction costs no round trip of its own.
    Pending {
        at: usize,
    },
    /// BEGIN was sent; its reply is still to be read.
    Sent,
    Open,
    /// A FAILURE ended it; the RESET queued rolls it back.
    Failed,
}

/// The result being read.
#[derive(Clone, Copy, Debug, Default)]
struct Res {
    /// Its records have not all been read: by the caller, or after the
    /// caller dropped it, by the driver.
    open: bool,
    /// A PULL is out.
    pulling: bool,
    /// The last PULL said there are more records.
    more: bool,
    /// A RESET sent after the PULL ends the result: what the server holds
    /// needs no DISCARD.
    reset: bool,
}

pub(crate) struct Core<S> {
    pub(crate) io: Io<S>,
    broken: bool,
    major: u8,
    minor: u8,
    utc: bool,
    server: String,
    connection_id: String,
    database: String,
    fetch: i64,
    pub(crate) max_retry_time: Duration,
    bookmark: String,
    /// The current result's field names: their bytes and ranges.
    names: Vec<u8>,
    keys: Vec<(u32, u32)>,
    /// The record being served: where its values are in the message.
    spans: Vec<(u32, u32)>,
    msg: (usize, usize),
    res: Res,
    tx: Tx,
    summary: Summary,
    /// Replies to messages sent, or queued in `wbuf`, that nobody waits
    /// for: a RESET, a DISCARD, a ROLLBACK queued by a drop. Read and let
    /// go ahead of the next request's own.
    skip: u32,
    /// A FAILURE left the server ignoring everything until a RESET: one is
    /// sent ahead of the next request.
    need_reset: bool,
    /// The last query's notifications: empty, and nothing allocated, for
    /// most queries.
    notes: Vec<Notification>,
    /// The last query's plan or profile, from `EXPLAIN` or `PROFILE`.
    plan: Option<Box<Plan>>,
    /// The routing context a `ROUTE` sends: the URL's, or the address.
    routing: Vec<(String, String)>,
    /// `host:port`, as connected to.
    pub(crate) address: String,
}

/// Who a connection logs in as.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Auth<'a> {
    None,
    Basic { user: &'a str, password: &'a str, realm: &'a str },
    Bearer(&'a str),
}

impl<'a> Auth<'a> {
    pub(crate) fn of(config: &'a Config) -> Self {
        if !config.bearer.is_empty() {
            Auth::Bearer(&config.bearer)
        } else if config.user.is_empty() {
            Auth::None
        } else {
            Auth::Basic { user: &config.user, password: &config.password, realm: &config.realm }
        }
    }

    fn len(self) -> usize {
        match self {
            Auth::None => 1,
            Auth::Bearer(_) => 2,
            Auth::Basic { realm, .. } => 3 + !realm.is_empty() as usize,
        }
    }

    /// The token's entries (not its map header).
    fn write(self, w: &mut Writer<'_>) -> Result<()> {
        w.key("scheme")?;
        match self {
            Auth::None => w.string("none"),
            Auth::Bearer(t) => {
                w.string("bearer")?;
                w.key("credentials")?;
                w.string(t)
            }
            Auth::Basic { user, password, realm } => {
                w.string("basic")?;
                w.key("principal")?;
                w.string(user)?;
                w.key("credentials")?;
                w.string(password)?;
                if !realm.is_empty() {
                    w.key("realm")?;
                    w.string(realm)?;
                }
                Ok(())
            }
        }
    }
}

impl<S> std::fmt::Debug for Core<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("server", &self.server)
            .field("bolt", &(self.major, self.minor))
            .field("closed", &self.broken)
            .finish_non_exhaustive()
    }
}

impl<S: Connect> Core<S> {
    pub(crate) async fn connect_config(config: &Config) -> Result<Self> {
        let mut stream = S::connect_tcp(&config.host, config.port, config.connect_timeout).await?;
        stream.set_timeout(config.connect_timeout)?;
        if config.tls != Tls::Off {
            stream = start_tls(config, stream).await?;
        }
        let mut c = Core {
            io: Io::new(stream, MAX_MESSAGE),
            broken: false,
            major: 0,
            minor: 0,
            utc: false,
            server: String::new(),
            connection_id: String::new(),
            database: config.database.clone(),
            fetch: config.fetch_size,
            max_retry_time: config.max_retry_time,
            // Room for any bookmark, so a longer one later does not grow it.
            bookmark: String::with_capacity(256),
            names: Vec::new(),
            keys: Vec::new(),
            spans: Vec::new(),
            msg: (0, 0),
            res: Res::default(),
            tx: Tx::None,
            summary: Summary::default(),
            skip: 0,
            need_reset: false,
            notes: Vec::new(),
            plan: None,
            address: if config.host.contains(':') {
                format!("[{}]:{}", config.host, config.port)
            } else {
                format!("{}:{}", config.host, config.port)
            },
            routing: match &config.routing {
                Some(r) => r.clone(),
                None => vec![("address".to_string(), format!("{}:{}", config.host, config.port))],
            },
        };
        let r = async {
            c.handshake().await?;
            c.login(config).await?;
            c.io.stream.set_timeout(config.io_timeout)?;
            Ok(())
        }
        .await;
        match r {
            Ok(()) => Ok(c),
            Err(e) => {
                c.close_now();
                Err(e)
            }
        }
    }

    /// Agrees on a Bolt version: 5.8 to 5.0, or 4.4.
    async fn handshake(&mut self) -> Result<()> {
        self.io.send_raw(&[0x60, 0x60, 0xB0, 0x17, 0, 8, 8, 5, 0, 0, 4, 4, 0, 0, 0, 0, 0, 0, 0, 0]).await?;
        let mut v = [0u8; 4];
        self.io.read_raw(&mut v).await?;
        let [_, _, minor, major] = v;
        self.major = major;
        self.minor = minor;
        self.utc = match (major, minor) {
            (5, 0..=8) => true,
            (4, 4) => false,
            (0, 0) => return Err(Error::Protocol("the server speaks no Bolt version this driver does")),
            _ => return Err(Error::Protocol("the server chose a Bolt version that was not offered")),
        };
        Ok(())
    }

    fn at_least(&self, major: u8, minor: u8) -> bool {
        minor_at_least(self.major, self.minor, major, minor)
    }

    fn write_logon(&mut self, auth: Auth<'_>) -> Result<()> {
        let at = io::begin(&mut self.io.wbuf);
        let mut w = self.writer();
        w.structure(1, LOGON);
        w.map(auth.len())?;
        auth.write(&mut w)?;
        io::end(&mut self.io.wbuf, at);
        Ok(())
    }

    /// Logs in again as someone else, on the same connection: LOGOFF and
    /// LOGON in one write (Bolt 5.1 on).
    pub(crate) async fn reauth(&mut self, auth: Auth<'_>) -> Result<()> {
        if !self.at_least(5, 1) {
            return Err(Error::Usage("logging in again needs Bolt 5.1, from Neo4j 5.5 on"));
        }
        if self.tx != Tx::None {
            return Err(Error::Usage("logging in again inside a transaction"));
        }
        let r = async {
            self.settle().await?;
            let mark = self.io.wbuf.len();
            self.simple(LOGOFF);
            if let Err(e) = self.write_logon(auth) {
                self.io.wbuf.truncate(mark);
                return Err(e);
            }
            self.send().await?;
            let off = self.reply().await;
            // LOGON's reply comes after a failed LOGOFF too: IGNORED.
            let on = self.reply().await;
            off?;
            on
        }
        .await;
        match r {
            Ok(()) => Ok(()),
            // A refused login leaves the connection logged in as nobody.
            Err(e) => {
                self.close_now();
                Err(e)
            }
        }
    }

    /// Asks the server for the routing table of `database` (empty: the
    /// user's home database).
    pub(crate) async fn route(&mut self, database: &str, bookmarks: &[&str]) -> Result<RoutingTable> {
        if self.tx != Tx::None {
            return Err(Error::Usage("ROUTE inside a transaction"));
        }
        if !self.at_least(4, 4) {
            return Err(Error::Usage("ROUTE needs Bolt 4.4"));
        }
        let r = async {
            self.settle().await?;
            let at = io::begin(&mut self.io.wbuf);
            let routing = std::mem::take(&mut self.routing);
            let mut w = Writer { buf: &mut self.io.wbuf, utc: self.utc };
            let written = (|| {
                w.structure(3, ROUTE);
                w.map(routing.len())?;
                for (k, v) in &routing {
                    w.key(k)?;
                    w.string(v)?;
                }
                w.list(bookmarks.len())?;
                for b in bookmarks {
                    w.string(b)?;
                }
                w.map(!database.is_empty() as usize)?;
                if !database.is_empty() {
                    w.key("db")?;
                    w.string(database)?;
                }
                Ok(())
            })();
            self.routing = routing;
            if let Err(e) = written {
                self.io.wbuf.truncate(at);
                return Err(e);
            }
            io::end(&mut self.io.wbuf, at);
            self.send().await?;
            self.reply().await?;
            match meta_in(&self.io.buf, self.msg)?.value("rt")? {
                Some(Value::Map(rt)) => info::routing_table(rt),
                _ => Err(Error::Protocol("a ROUTE reply without its table")),
            }
        }
        .await;
        r.map_err(|e| self.fatal(e))
    }

    /// The last query's notifications.
    pub(crate) fn notifications(&self) -> &[Notification] {
        &self.notes
    }

    /// The last query's plan or profile.
    pub(crate) fn plan(&self) -> Option<&Plan> {
        self.plan.as_deref()
    }

    fn writer(&mut self) -> Writer<'_> {
        Writer { buf: &mut self.io.wbuf, utc: self.utc }
    }

    /// HELLO, and LOGON from Bolt 5.1, in one write.
    async fn login(&mut self, config: &Config) -> Result<()> {
        let logon = self.at_least(5, 1);
        let bolt_agent = self.at_least(5, 3);
        let patch = self.major == 4;
        let auth = Auth::of(config);
        let filters = self.at_least(5, 2);
        let severity = config.min_severity.filter(|_| filters);
        let disabled = filters && !config.disabled_classifications.is_empty();
        // Renamed in Bolt 5.6.
        let disabled_key = if self.at_least(5, 6) {
            "notifications_disabled_classifications"
        } else {
            "notifications_disabled_categories"
        };
        let mut n = 1
            + config.routing.is_some() as usize
            + bolt_agent as usize
            + patch as usize
            + severity.is_some() as usize
            + disabled as usize;
        if !logon {
            n += auth.len();
        }
        let at = io::begin(&mut self.io.wbuf);
        let mut w = self.writer();
        w.structure(1, HELLO);
        w.map(n)?;
        w.key("user_agent")?;
        w.string(&config.user_agent)?;
        if let Some(routing) = &config.routing {
            w.key("routing")?;
            w.map(routing.len())?;
            for (k, v) in routing {
                w.key(k)?;
                w.string(v)?;
            }
        }
        if bolt_agent {
            w.key("bolt_agent")?;
            w.map(3)?;
            w.key("product")?;
            w.string(&config.user_agent)?;
            w.key("platform")?;
            w.string(&format!("{}; {}", std::env::consts::OS, std::env::consts::ARCH))?;
            w.key("language")?;
            w.string("Rust")?;
        }
        if patch {
            w.key("patch_bolt")?;
            w.list(1)?;
            w.string("utc")?;
        }
        if let Some(sev) = severity {
            w.key("notifications_minimum_severity")?;
            w.string(sev.as_str())?;
        }
        if disabled {
            w.key(disabled_key)?;
            w.list(config.disabled_classifications.len())?;
            for c in &config.disabled_classifications {
                w.string(c)?;
            }
        }
        if !logon {
            auth.write(&mut w)?;
        }
        io::end(&mut self.io.wbuf, at);
        if logon {
            self.write_logon(auth)?;
        }
        self.io.flush().await?;
        let hello = self.reply().await;
        let r = hello.and_then(|()| {
            let meta = meta_in(&self.io.buf, self.msg)?;
            for e in meta.iter() {
                let (k, v) = e?;
                match k {
                    "server" => self.server = String::from_bolt(v)?,
                    "connection_id" => self.connection_id = String::from_bolt(v)?,
                    "patch_bolt" => {
                        if let Value::List(l) = v {
                            if l.iter_as::<&str>().any(|p| p.is_ok_and(|p| p == "utc")) {
                                self.utc = true;
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(())
        });
        if logon {
            // LOGON's reply comes even after a failed HELLO: IGNORED.
            let l = self.reply().await;
            r?;
            l?;
        } else {
            r?;
        }
        Ok(())
    }

    // ---- State ----

    pub(crate) fn fatal(&mut self, e: Error) -> Error {
        if e.is_fatal() {
            self.close_now();
        }
        e
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        if self.io.interrupted {
            // A future was dropped while it waited on the socket.
            self.close_now();
        }
        if self.broken {
            return Err(Error::Closed);
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken || self.io.interrupted
    }

    pub(crate) fn check_conn(&mut self) -> bool {
        // Replies still owed (a dropped transaction's ROLLBACK or RESET) may
        // be arriving: they are read before the next request, so bytes on
        // the socket are no sign of a broken connection then.
        let owed = self.skip > 0;
        if self.is_closed() || (!owed && (self.io.has_buffered() || !self.io.stream.idle_ok())) {
            self.close_now();
        }
        !self.broken
    }

    pub(crate) fn close_now(&mut self) {
        self.broken = true;
        self.res = Res::default();
        self.io.shutdown();
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        if !self.is_closed() {
            self.io.wbuf.clear();
            let at = io::begin(&mut self.io.wbuf);
            self.writer().structure(0, GOODBYE);
            io::end(&mut self.io.wbuf, at);
            let _ = self.io.flush().await;
        }
        self.close_now();
        Ok(())
    }

    pub(crate) fn server_agent(&self) -> &str {
        &self.server
    }

    pub(crate) fn protocol_version(&self) -> (u8, u8) {
        (self.major, self.minor)
    }

    pub(crate) fn last_bookmark(&self) -> &str {
        &self.bookmark
    }

    pub(crate) fn summary(&self) -> Summary {
        self.summary
    }

    pub(crate) fn in_tx(&self) -> bool {
        self.tx != Tx::None
    }

    // ---- Messages ----

    /// A message of no fields.
    fn simple(&mut self, tag: u8) {
        let at = io::begin(&mut self.io.wbuf);
        self.writer().structure(0, tag);
        io::end(&mut self.io.wbuf, at);
    }

    /// PULL or DISCARD of `n` records (`-1` all), of the last query.
    fn pull(&mut self, tag: u8, n: i64, qid: bool) -> Result<()> {
        let at = io::begin(&mut self.io.wbuf);
        let mut w = self.writer();
        w.structure(1, tag);
        w.map(1 + qid as usize)?;
        w.key("n")?;
        w.int(n);
        if qid {
            w.key("qid")?;
            w.int(-1);
        }
        io::end(&mut self.io.wbuf, at);
        Ok(())
    }

    /// The map of a BEGIN, or an auto-commit RUN's: database, bookmarks,
    /// mode, timeout, metadata, impersonation.
    fn extra(&mut self, cfg: &TxConfig<'_>) -> Result<()> {
        let db = cfg.database.unwrap_or(&self.database);
        let utc = self.utc;
        let mut w = Writer { buf: &mut self.io.wbuf, utc };
        let n = !db.is_empty() as usize
            + !cfg.bookmarks.is_empty() as usize
            + cfg.read_only as usize
            + cfg.timeout.is_some() as usize
            + cfg.metadata.is_some() as usize
            + cfg.impersonate.is_some() as usize;
        w.map(n)?;
        if !db.is_empty() {
            w.key("db")?;
            w.string(db)?;
        }
        if !cfg.bookmarks.is_empty() {
            w.key("bookmarks")?;
            cfg.bookmarks.to_bolt(&mut w)?;
        }
        if cfg.read_only {
            w.key("mode")?;
            w.string("r")?;
        }
        if let Some(t) = cfg.timeout {
            w.key("tx_timeout")?;
            w.int((t.as_millis() as i64).max(1));
        }
        if let Some(m) = cfg.metadata {
            w.key("tx_metadata")?;
            m.to_bolt(&mut w)?;
        }
        if let Some(u) = cfg.impersonate {
            w.key("imp_user")?;
            w.string(u)?;
        }
        Ok(())
    }

    // ---- Replies ----

    /// Reads the next message; returns its tag.
    async fn read(&mut self) -> Result<u8> {
        self.msg = self.io.read_message().await?;
        match self.body() {
            [m, tag, ..] if m & 0xF0 == 0xB0 => Ok(*tag),
            _ => Err(Error::Protocol("a message that is not a structure")),
        }
    }

    /// The message being served.
    fn body(&self) -> &[u8] {
        self.io.buf.get(self.msg.0..self.msg.1).unwrap_or_default()
    }

    /// The metadata map of the SUCCESS or FAILURE being served.
    fn meta(&self) -> Result<Map<'_>> {
        meta_in(&self.io.buf, self.msg)
    }

    /// The FAILURE being served, as an error.
    fn failure(&self) -> Error {
        let mut e = DbError::default();
        if let Ok(m) = self.meta() {
            for (k, v) in m.iter().flatten() {
                match k {
                    "code" | "neo4j_code" => e.code = String::from_bolt(v).unwrap_or_default(),
                    "message" => e.message = String::from_bolt(v).unwrap_or_default(),
                    "gql_status" => e.gql_status = String::from_bolt(v).unwrap_or_default(),
                    _ => {}
                }
            }
        }
        Error::Db(Box::new(e))
    }

    /// Reads one summary: SUCCESS is `Ok`, FAILURE the server's error, which
    /// leaves the server ignoring everything until a RESET.
    async fn reply(&mut self) -> Result<()> {
        match self.read().await? {
            SUCCESS => Ok(()),
            FAILURE => {
                self.failed();
                Err(self.failure())
            }
            IGNORED => Err(Error::Protocol("the server ignored a request")),
            RECORD => Err(Error::Protocol("a record where a summary belongs")),
            _ => Err(Error::Protocol("an unknown message")),
        }
    }

    /// After a FAILURE: the server wants a RESET, and a transaction is over.
    fn failed(&mut self) {
        self.need_reset = true;
        if self.tx != Tx::None {
            self.tx = Tx::Failed;
        }
        self.res = Res::default();
    }

    /// Reads the replies nobody waits for, and the IGNORED that follow a
    /// FAILURE in the same write.
    async fn skip_replies(&mut self) -> Result<()> {
        while self.skip > 0 {
            match self.read().await? {
                RECORD => continue,
                FAILURE => self.failed(),
                _ => {}
            }
            self.skip -= 1;
        }
        Ok(())
    }

    /// Settles what earlier calls left: the rest of a result dropped before
    /// its end (its PULL's records are read and let go, and a DISCARD asks
    /// the server to drop what it has not sent), and a RESET after a
    /// FAILURE. Reads what is already on its way; writes only into `wbuf`,
    /// to go out with the request that follows.
    async fn settle(&mut self) -> Result<()> {
        self.check()?;
        if self.res.open {
            if self.res.pulling {
                loop {
                    match self.read().await? {
                        RECORD => continue,
                        SUCCESS => {
                            self.res.more = self.meta()?.get::<Option<bool>>("has_more")?.unwrap_or(false);
                            break;
                        }
                        FAILURE => {
                            self.failed();
                            break;
                        }
                        _ => break,
                    }
                }
                self.res.pulling = false;
            }
            if self.res.more && !self.need_reset && !self.res.reset {
                self.pull(DISCARD, -1, self.tx != Tx::None)?;
                self.skip += 1;
            }
            self.res = Res::default();
        }
        if self.need_reset {
            // Ahead of anything else queued: a BEGIN queued after the
            // failure would be lost to it. Nothing is queued then: a
            // failure ends what was.
            self.need_reset = false;
            self.simple(RESET);
            self.skip += 1;
        }
        Ok(())
    }

    /// Sends what is queued and reads the replies nobody waits for, then
    /// BEGIN's if it went out with this write.
    async fn send(&mut self) -> Result<()> {
        self.io.flush().await?;
        self.skip_replies().await?;
        if self.tx == Tx::Sent {
            match self.reply().await {
                Ok(()) => self.tx = Tx::Open,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    // ---- Queries ----

    /// RUN, then PULL `fetch` records (or DISCARD them all, for `execute`),
    /// in one write; reads RUN's reply and the field names.
    async fn run<P: Params + ?Sized>(
        &mut self,
        query: &str,
        params: &P,
        cfg: Option<&TxConfig<'_>>,
        discard: bool,
    ) -> Result<()> {
        if self.tx == Tx::Failed {
            return Err(Error::Usage("the transaction failed; roll it back"));
        }
        if cfg.is_some() && self.tx != Tx::None {
            return Err(Error::Usage("a configuration for a query inside a transaction; give it to begin_with"));
        }
        // A BEGIN still queued was settled for when it was written.
        if !matches!(self.tx, Tx::Pending { .. }) {
            self.settle().await?;
        }
        let mark = self.io.wbuf.len();
        let r = (|| {
            let at = io::begin(&mut self.io.wbuf);
            let mut w = self.writer();
            w.structure(3, RUN);
            w.string(query)?;
            params.encode(&mut w)?;
            match cfg {
                Some(c) => self.extra(c)?,
                // Auto-commit: the connection's database, if it has one.
                None if self.tx == Tx::None => self.extra(&TxConfig::default())?,
                None => self.writer().map(0)?,
            }
            io::end(&mut self.io.wbuf, at);
            if discard { self.pull(DISCARD, -1, false) } else { self.pull(PULL, self.fetch, false) }
        })();
        if let Err(e) = r {
            // A parameter that cannot be sent: nothing goes out.
            self.io.wbuf.truncate(mark);
            return Err(e);
        }
        if let Tx::Pending { .. } = self.tx {
            self.tx = Tx::Sent;
        }
        let r = async {
            if let Err(e) = self.send().await {
                // BEGIN failed: RUN and PULL were ignored.
                if e.as_db().is_some() {
                    self.skip += 2;
                    self.skip_replies().await?;
                }
                return Err(e);
            }
            match self.reply().await {
                Ok(()) => {}
                Err(e) => {
                    if e.as_db().is_some() {
                        self.skip += 1; // PULL's IGNORED
                        self.skip_replies().await?;
                    }
                    return Err(e);
                }
            }
            self.summary = Summary::default();
            self.notes.clear();
            self.plan = None;
            self.names.clear();
            self.keys.clear();
            let meta = meta_in(&self.io.buf, self.msg)?;
            let mut names = std::mem::take(&mut self.names);
            let mut keys = std::mem::take(&mut self.keys);
            let mut t_first = 0;
            for e in meta.iter() {
                let (k, v) = e?;
                match k {
                    "fields" => {
                        for f in crate::packstream::List::from_bolt(v)?.iter_as::<&str>() {
                            let f = f?;
                            let s = names.len() as u32;
                            names.extend_from_slice(f.as_bytes());
                            keys.push((s, names.len() as u32));
                        }
                    }
                    "t_first" => t_first = int_or_zero(v),
                    _ => {}
                }
            }
            self.names = names;
            self.keys = keys;
            self.summary.available_after_ms = t_first;
            self.res = Res { open: true, pulling: true, ..Res::default() };
            Ok(())
        }
        .await;
        r.map_err(|e| self.fatal(e))
    }

    /// Reads the next record of the open result, asking for the next batch
    /// when this one is done. `None` at the end, with the summary read.
    pub(crate) async fn next_row(&mut self) -> Result<bool> {
        let r = self.next_row_inner().await;
        r.map_err(|e| self.fatal(e))
    }

    async fn next_row_inner(&mut self) -> Result<bool> {
        self.check()?;
        loop {
            if !self.res.open {
                return Ok(false);
            }
            if !self.res.pulling {
                if !self.res.more {
                    self.res.open = false;
                    return Ok(false);
                }
                let qid = self.tx != Tx::None;
                self.pull(PULL, self.fetch, qid)?;
                self.io.flush().await?;
                self.res.pulling = true;
            }
            match self.read().await? {
                RECORD => {
                    self.record()?;
                    return Ok(true);
                }
                SUCCESS => {
                    self.res.pulling = false;
                    if self.end_of_batch()? {
                        self.res.more = true;
                        continue;
                    }
                    self.res = Res::default();
                    return Ok(false);
                }
                FAILURE => {
                    self.failed();
                    return Err(self.failure());
                }
                _ => return Err(Error::Protocol("an unexpected reply to PULL")),
            }
        }
    }

    /// Reads the record being served: where each value is, each checked
    /// once here, so reading a value later is a slice.
    fn record(&mut self) -> Result<()> {
        let (s, e) = self.msg;
        let body = self.io.buf.get(s..e).unwrap_or_default();
        // The structure's marker and tag, then one field: a list.
        let mut r = Reader::new(body.get(2..).unwrap_or_default());
        let n = r.list_head()?;
        if n != self.keys.len() {
            return Err(Error::Protocol("a record with another number of values than fields"));
        }
        self.spans.clear();
        let total = body.len();
        for _ in 0..n {
            let start = total.saturating_sub(r.buf.len());
            r.skip(0)?;
            let end = total.saturating_sub(r.buf.len());
            self.spans.push((start as u32, end as u32));
        }
        if !r.buf.is_empty() {
            return Err(Error::Protocol("bytes after a record's values"));
        }
        Ok(())
    }

    /// Reads the SUCCESS that ends a batch: whether more records wait, or
    /// else the summary.
    fn end_of_batch(&mut self) -> Result<bool> {
        let meta = meta_in(&self.io.buf, self.msg)?;
        let mut more = false;
        let mut summary = self.summary;
        let mut bookmark = None;
        for e in meta.iter() {
            let (k, v) = e?;
            match k {
                "has_more" => more = bool::from_bolt(v)?,
                "bookmark" => bookmark = Some(<&str>::from_bolt(v)?),
                "t_last" => summary.consumed_after_ms = int_or_zero(v),
                "statuses" | "notifications" => {
                    if let Value::List(l) = v {
                        info::notifications(l, &mut self.notes)?;
                    }
                }
                "plan" | "profile" => {
                    if let Value::Map(m) = v {
                        self.plan = Some(Box::new(info::plan(m, 0)?));
                    }
                }
                "type" => {
                    summary.query_type = match <&str>::from_bolt(v)? {
                        "r" => Some(QueryType::Read),
                        "w" => Some(QueryType::Write),
                        "rw" => Some(QueryType::ReadWrite),
                        "s" => Some(QueryType::Schema),
                        _ => None,
                    }
                }
                "stats" => {
                    for s in Map::from_bolt(v)?.iter() {
                        let (k, v) = s?;
                        let n = int_or_zero(v);
                        match k {
                            "nodes-created" => summary.nodes_created = n,
                            "nodes-deleted" => summary.nodes_deleted = n,
                            "relationships-created" => summary.relationships_created = n,
                            "relationships-deleted" => summary.relationships_deleted = n,
                            "properties-set" => summary.properties_set = n,
                            "labels-added" => summary.labels_added = n,
                            "labels-removed" => summary.labels_removed = n,
                            "indexes-added" => summary.indexes_added = n,
                            "indexes-removed" => summary.indexes_removed = n,
                            "constraints-added" => summary.constraints_added = n,
                            "constraints-removed" => summary.constraints_removed = n,
                            "system-updates" => summary.system_updates = n,
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        if let Some(b) = bookmark {
            // The buffer keeps its room: no allocation once warm.
            self.bookmark.clear();
            self.bookmark.push_str(b);
        }
        self.summary = summary;
        Ok(more)
    }

    /// The record being served.
    pub(crate) fn row(&self) -> Row<'_> {
        Row { body: self.body(), spans: &self.spans, columns: self.columns() }
    }

    /// The current result's field names.
    pub(crate) fn columns(&self) -> Columns<'_> {
        Columns { names: &self.names, spans: &self.keys }
    }

    /// Reads and lets go of the rest of the open result.
    pub(crate) async fn finish(&mut self) -> Result<Summary> {
        while self.next_row().await? {}
        Ok(self.summary)
    }

    pub(crate) async fn query<P: Params + ?Sized>(
        &mut self,
        query: &str,
        params: &P,
        cfg: Option<&TxConfig<'_>>,
    ) -> Result<()> {
        self.run(query, params, cfg, false).await
    }

    pub(crate) async fn execute<P: Params + ?Sized>(
        &mut self,
        query: &str,
        params: &P,
        cfg: Option<&TxConfig<'_>>,
    ) -> Result<Summary> {
        self.run(query, params, cfg, true).await?;
        let r = async {
            match self.read().await? {
                SUCCESS => {
                    self.end_of_batch()?;
                    self.res = Res::default();
                    Ok(self.summary)
                }
                FAILURE => {
                    self.failed();
                    Err(self.failure())
                }
                _ => Err(Error::Protocol("an unexpected reply to DISCARD")),
            }
        }
        .await;
        r.map_err(|e| self.fatal(e))
    }

    pub(crate) async fn query_opt<R: FromRow, P: Params + ?Sized>(
        &mut self,
        query: &str,
        params: &P,
    ) -> Result<Option<R>> {
        self.run(query, params, None, false).await?;
        if !self.next_row().await? {
            return Ok(None);
        }
        let v = R::from_row(&self.row());
        if self.next_row().await? {
            self.finish().await?;
            return Err(Error::TooManyRows);
        }
        v.map(Some)
    }

    pub(crate) async fn for_each<P: Params + ?Sized, F>(&mut self, query: &str, params: &P, mut f: F) -> Result<u64>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        self.run(query, params, None, false).await?;
        let mut n = 0;
        let mut err = None;
        while self.next_row().await? {
            if err.is_none() {
                match f(&self.row()) {
                    Ok(()) => n += 1,
                    Err(e) => err = Some(e),
                }
            }
        }
        err.map_or(Ok(n), Err)
    }

    pub(crate) async fn query_all<R: FromRow, P: Params + ?Sized>(
        &mut self,
        query: &str,
        params: &P,
    ) -> Result<Vec<R>> {
        let mut out = Vec::new();
        self.for_each(query, params, |r| {
            out.push(R::from_row(r)?);
            Ok(())
        })
        .await?;
        Ok(out)
    }

    // ---- Transactions ----

    /// Queues BEGIN, to go out with the first query.
    pub(crate) async fn begin(&mut self, cfg: &TxConfig<'_>) -> Result<()> {
        if self.tx != Tx::None {
            return Err(Error::Usage("a transaction is already open on the connection"));
        }
        self.settle().await.map_err(|e| self.fatal(e))?;
        let at = self.io.wbuf.len();
        let m = io::begin(&mut self.io.wbuf);
        self.writer().structure(1, BEGIN);
        if let Err(e) = self.extra(cfg) {
            self.io.wbuf.truncate(at);
            return Err(e);
        }
        io::end(&mut self.io.wbuf, m);
        self.tx = Tx::Pending { at };
        Ok(())
    }

    /// COMMIT, or ROLLBACK.
    pub(crate) async fn end_tx(&mut self, commit: bool) -> Result<()> {
        let r = self.end_tx_inner(commit).await;
        r.map_err(|e| self.fatal(e))
    }

    async fn end_tx_inner(&mut self, commit: bool) -> Result<()> {
        match self.tx {
            Tx::None => return Err(Error::Usage("no transaction is open")),
            Tx::Pending { at } => {
                // Nothing ran: nothing to send.
                self.io.wbuf.truncate(at);
                self.tx = Tx::None;
                return Ok(());
            }
            Tx::Failed => {
                self.tx = Tx::None;
                // The queued RESET rolls it back on the server.
                return if commit { Err(Error::Usage("the transaction failed and was rolled back")) } else { Ok(()) };
            }
            Tx::Sent | Tx::Open => {}
        }
        self.settle().await?;
        self.simple(if commit { COMMIT } else { ROLLBACK });
        self.tx = Tx::Open;
        let r = async {
            self.send().await?;
            self.reply().await?;
            if commit {
                let b = meta_in(&self.io.buf, self.msg)?.get::<Option<&str>>("bookmark")?;
                if let Some(b) = b {
                    self.bookmark.clear();
                    self.bookmark.push_str(b);
                }
            }
            Ok(())
        }
        .await;
        self.tx = Tx::None;
        r
    }

    /// What dropping an unsettled transaction does without waiting: its
    /// rollback is queued and sent at once if the socket takes it; its
    /// reply is read ahead of the next request's.
    pub(crate) fn drop_tx(&mut self) {
        match self.tx {
            Tx::None => return,
            Tx::Pending { at } => self.io.wbuf.truncate(at),
            Tx::Failed => {}
            Tx::Sent | Tx::Open => {
                if self.is_closed() {
                    self.tx = Tx::None;
                    return;
                }
                // RESET ends a result the server still holds as well as the
                // transaction; ROLLBACK would be refused while one is open.
                // Records already on their way are read by `settle`, ahead
                // of RESET's reply, as they come.
                if self.res.open {
                    self.res.reset = true;
                    if !self.res.pulling {
                        self.res = Res::default();
                    }
                    self.simple(RESET);
                } else {
                    self.simple(ROLLBACK);
                }
                self.skip += 1;
                self.flush_now();
            }
        }
        self.tx = Tx::None;
    }

    /// Sends what is queued if the socket takes it at once.
    fn flush_now(&mut self) {
        if !self.io.wbuf.is_empty() && !matches!(dbio_core::transport::poll_once(self.io.flush()), Some(Ok(()))) {
            self.close_now();
        }
    }

    /// RESET, which also checks the connection: one round trip.
    pub(crate) async fn ping(&mut self) -> Result<()> {
        if self.tx != Tx::None {
            return Err(Error::Usage("ping inside a transaction would end it"));
        }
        let r = async {
            self.settle().await?;
            self.simple(RESET);
            self.send().await?;
            self.reply().await
        }
        .await;
        r.map_err(|e| self.fatal(e))
    }
}

fn minor_at_least(major: u8, minor: u8, want_major: u8, want_minor: u8) -> bool {
    (major, minor) >= (want_major, want_minor)
}

/// The metadata map of the SUCCESS or FAILURE at `msg` in `buf`. A free
/// function, so it borrows the buffer alone.
fn meta_in(buf: &[u8], msg: (usize, usize)) -> Result<Map<'_>> {
    let fields = buf.get(msg.0..msg.1).and_then(|b| b.get(2..)).unwrap_or_default();
    match Reader::new(fields).value()? {
        Value::Map(m) => Ok(m),
        _ => Err(Error::Protocol("a summary without its map")),
    }
}

#[cfg(feature = "tls")]
async fn start_tls<S: Connect>(config: &Config, sock: S) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let mode = match config.tls {
        Tls::Verify => TlsMode::VerifyFull,
        _ => TlsMode::Unverified,
    };
    let options = TlsOptions { mode, root_cert: config.tls_ca.clone(), client_cert: None, client_key: None };
    sock.start_tls(&options, &config.host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn start_tls<S: Connect>(_: &Config, _: S) -> Result<S> {
    Err(Error::Config("TLS needs this crate's tls feature"))
}

/// An integer of a summary; anything else, such as `contains-updates`'s
/// boolean, as 0. No error is made, so nothing is allocated.
#[inline]
fn int_or_zero(v: Value<'_>) -> i64 {
    match v {
        Value::Int(n) => n,
        _ => 0,
    }
}
