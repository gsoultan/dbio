//! What a summary says beyond its counters: notifications and query plans;
//! and what a router says: the routing table.

use crate::error::{Error, Result};
use crate::packstream::{List, Map, Value};
use std::time::Duration;

/// The lowest severity of notification a server sends, set on the
/// connection with [`Config::notifications`](crate::Config::notifications).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    /// Warnings and information.
    Information,
    /// Warnings only.
    Warning,
    /// None at all: the server saves building them.
    Off,
}

impl Severity {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Severity::Information => "INFORMATION",
            Severity::Warning => "WARNING",
            Severity::Off => "OFF",
        }
    }
}

/// Where in the query a notification points.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Position {
    /// The character offset, from 0.
    pub offset: i64,
    /// The line, from 1.
    pub line: i64,
    /// The column, from 1.
    pub column: i64,
}

/// A notification of the server's about a query: a warning (a cartesian
/// product, an unknown label) or a hint. Bolt 5.6 on sends them as GQL
/// status objects, before as notifications; both read into this.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Notification {
    /// The Neo4j code, such as
    /// `Neo.ClientNotification.Statement.CartesianProduct`.
    pub code: String,
    /// The GQL status, such as `03N90`; empty before Bolt 5.6.
    pub gql_status: String,
    /// A short title.
    pub title: String,
    /// What it means.
    pub description: String,
    /// `WARNING` or `INFORMATION`.
    pub severity: String,
    /// Its classification (its category before Bolt 5.6): `PERFORMANCE`,
    /// `UNRECOGNIZED`, `DEPRECATION`, `HINT`, ...
    pub classification: String,
    /// Where in the query, if the server says.
    pub position: Option<Position>,
}

/// A query's plan, from `EXPLAIN`, or its profile, from `PROFILE`: a tree
/// of operators.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Plan {
    /// The operator, such as `NodeByLabelScan@neo4j`.
    pub operator: String,
    /// The variables it binds.
    pub identifiers: Vec<String>,
    /// Its arguments (`Details`, `EstimatedRows`, `planner`, ...).
    pub args: Vec<(String, PlanArg)>,
    /// What a `PROFILE` counted; `None` for an `EXPLAIN`.
    pub profile: Option<Profile>,
    /// The operators feeding it.
    pub children: Vec<Plan>,
}

/// An argument of a plan's operator.
#[derive(Clone, Debug, PartialEq)]
pub enum PlanArg {
    /// Null.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// A float.
    Float(f64),
    /// A string, or a list or map written out as text.
    Text(String),
}

/// What a profiled operator did.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Profile {
    /// Database hits.
    pub db_hits: i64,
    /// Rows it produced.
    pub rows: i64,
    /// Page cache hits.
    pub page_cache_hits: i64,
    /// Page cache misses.
    pub page_cache_misses: i64,
    /// Hits over hits and misses.
    pub page_cache_hit_ratio: f64,
    /// Time spent, in nanoseconds, where the runtime measures it.
    pub time_ns: i64,
}

/// Which servers of a cluster serve a database, from `ROUTE`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoutingTable {
    /// The database it is for, as the server resolved it.
    pub database: String,
    /// How long it may be used.
    pub ttl: Duration,
    /// Where writes go: the leader.
    pub writers: Vec<String>,
    /// Where reads may go.
    pub readers: Vec<String>,
    /// Where the next `ROUTE` may go.
    pub routers: Vec<String>,
}

/// Plans deeper than this are refused: a hostile server cannot make the
/// reader recurse without end.
const MAX_PLAN_DEPTH: usize = 256;

fn text(v: Value<'_>) -> String {
    match v {
        Value::String(b) => String::from_utf8_lossy(b).into_owned(),
        _ => String::new(),
    }
}

fn int(v: Value<'_>) -> i64 {
    match v {
        Value::Int(n) => n,
        Value::Float(f) => f as i64,
        _ => 0,
    }
}

/// The notifications of a `statuses` (Bolt 5.6 on) or `notifications`
/// list, appended to `out`. A status with no Neo4j code (`00000`
/// successful completion, `02000` no data) is no notification and costs
/// nothing.
pub(crate) fn notifications(list: List<'_>, out: &mut Vec<Notification>) -> Result<()> {
    for item in list.iter() {
        let Value::Map(m) = item? else { continue };
        // Skipped without allocating: most statuses are bare completions.
        let Some(code) = m.value("neo4j_code")?.or(m.value("code")?) else { continue };
        let mut n = Notification { code: text(code), ..Notification::default() };
        for e in m.iter() {
            let (k, v) = e?;
            match k {
                "gql_status" => n.gql_status = text(v),
                "title" => n.title = text(v),
                "description" => n.description = text(v),
                "severity" => n.severity = text(v),
                "category" => n.classification = text(v),
                "position" => n.position = position(v)?,
                "diagnostic_record" => {
                    if let Value::Map(d) = v {
                        for e in d.iter() {
                            let (k, v) = e?;
                            match k {
                                "_severity" => n.severity = text(v),
                                "_classification" => n.classification = text(v),
                                "_position" => n.position = position(v)?,
                                _ => {}
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        out.push(n);
    }
    Ok(())
}

fn position(v: Value<'_>) -> Result<Option<Position>> {
    let Value::Map(m) = v else { return Ok(None) };
    let mut p = Position::default();
    for e in m.iter() {
        let (k, v) = e?;
        match k {
            "offset" => p.offset = int(v),
            "line" => p.line = int(v),
            "column" => p.column = int(v),
            _ => {}
        }
    }
    Ok(Some(p))
}

/// A `plan` or `profile` map, read into a tree.
pub(crate) fn plan(m: Map<'_>, depth: usize) -> Result<Plan> {
    if depth > MAX_PLAN_DEPTH {
        return Err(Error::Protocol("a plan nested too deep"));
    }
    let mut p = Plan::default();
    let mut prof = Profile::default();
    let mut profiled = false;
    for e in m.iter() {
        let (k, v) = e?;
        match k {
            "operatorType" => p.operator = text(v),
            "identifiers" => {
                if let Value::List(l) = v {
                    for i in l.iter() {
                        p.identifiers.push(text(i?));
                    }
                }
            }
            "args" => {
                if let Value::Map(a) = v {
                    for e in a.iter() {
                        let (k, v) = e?;
                        p.args.push((k.to_string(), arg(v)?));
                    }
                }
            }
            "children" => {
                if let Value::List(l) = v {
                    for c in l.iter() {
                        if let Value::Map(c) = c? {
                            p.children.push(plan(c, depth + 1)?);
                        }
                    }
                }
            }
            "dbHits" => (prof.db_hits, profiled) = (int(v), true),
            "rows" => (prof.rows, profiled) = (int(v), true),
            "pageCacheHits" => prof.page_cache_hits = int(v),
            "pageCacheMisses" => prof.page_cache_misses = int(v),
            "pageCacheHitRatio" => {
                if let Value::Float(f) = v {
                    prof.page_cache_hit_ratio = f;
                }
            }
            "time" => prof.time_ns = int(v),
            _ => {}
        }
    }
    p.profile = profiled.then_some(prof);
    Ok(p)
}

fn arg(v: Value<'_>) -> Result<PlanArg> {
    Ok(match v {
        Value::Null => PlanArg::Null,
        Value::Bool(b) => PlanArg::Bool(b),
        Value::Int(n) => PlanArg::Int(n),
        Value::Float(f) => PlanArg::Float(f),
        Value::String(_) => PlanArg::Text(text(v)),
        Value::List(l) => {
            let mut s = String::new();
            for (i, x) in l.iter().enumerate() {
                if i > 0 {
                    s.push_str(", ");
                }
                match arg(x?)? {
                    PlanArg::Text(t) => s.push_str(&t),
                    PlanArg::Int(n) => s.push_str(&n.to_string()),
                    PlanArg::Float(f) => s.push_str(&f.to_string()),
                    PlanArg::Bool(b) => s.push_str(if b { "true" } else { "false" }),
                    PlanArg::Null => s.push_str("null"),
                }
            }
            PlanArg::Text(s)
        }
        _ => PlanArg::Text(String::new()),
    })
}

/// The `rt` map of a `ROUTE` reply.
pub(crate) fn routing_table(m: Map<'_>) -> Result<RoutingTable> {
    let mut t = RoutingTable::default();
    for e in m.iter() {
        let (k, v) = e?;
        match k {
            "ttl" => t.ttl = Duration::from_secs(int(v).max(0) as u64),
            "db" => t.database = text(v),
            "servers" => {
                let Value::List(l) = v else { return Err(Error::Protocol("a routing table without its servers")) };
                for s in l.iter() {
                    let Value::Map(s) = s? else { continue };
                    let role: &str = s.get::<Option<&str>>("role")?.unwrap_or("");
                    let list = match role {
                        "WRITE" => &mut t.writers,
                        "READ" => &mut t.readers,
                        "ROUTE" => &mut t.routers,
                        _ => continue,
                    };
                    if let Some(Value::List(a)) = s.value("addresses")? {
                        for a in a.iter() {
                            list.push(text(a?));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    if t.routers.is_empty() {
        return Err(Error::Protocol("a routing table with no router"));
    }
    Ok(t)
}
