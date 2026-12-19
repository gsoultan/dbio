//! Request tracing: what a node recorded of a traced statement, read from
//! `system_traces`.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::proto::Consistency;
use crate::types::{Map, Uuid};
use dbio_core::connect::Connect;
use std::net::IpAddr;
use std::time::{Duration, SystemTime};

/// What a node recorded of a statement run with tracing on.
#[derive(Clone, Debug, PartialEq)]
pub struct Trace {
    /// The trace's id, as [`Conn::trace_id`](crate::Conn::trace_id) gave it.
    pub id: Uuid,
    /// The node that coordinated the request.
    pub coordinator: Option<IpAddr>,
    /// What the request was, such as `Execute CQL3 prepared query`.
    pub request: String,
    /// The request's parameters: the statement, the consistency, and more.
    pub parameters: Vec<(String, String)>,
    /// When the coordinator received it.
    pub started_at: Option<SystemTime>,
    /// How long it took, once the coordinator has recorded its end.
    pub duration: Option<Duration>,
    /// Each step, in the order the nodes recorded them.
    pub events: Vec<TraceEvent>,
}

impl Trace {
    /// Whether the coordinator had recorded the request's end when the
    /// trace was read; events of other nodes may still come after.
    pub fn is_complete(&self) -> bool {
        self.duration.is_some()
    }
}

/// One step of a [`Trace`].
#[derive(Clone, Debug, PartialEq)]
pub struct TraceEvent {
    /// When it happened.
    pub time: Option<SystemTime>,
    /// The node it happened on.
    pub source: Option<IpAddr>,
    /// What happened.
    pub activity: String,
    /// The thread it happened on.
    pub thread: String,
    /// The time since the request reached `source`.
    pub elapsed: Option<Duration>,
}

const SESSION_CQL: &str =
    "SELECT coordinator, request, parameters, started_at, duration FROM system_traces.sessions WHERE session_id = ?";
const EVENTS_CQL: &str = "SELECT toTimestamp(event_id), source, activity, thread, source_elapsed FROM system_traces.events WHERE session_id = ?";

/// How long reading a trace waits for its coordinator to record the end.
const TRACE_WAIT: Duration = Duration::from_secs(2);

impl<S: Connect> Core<S> {
    /// Reads a trace, waiting up to two seconds for the coordinator to
    /// record the request's end: nodes write traces as they go. A trace
    /// still unfinished then is returned as it stands.
    pub(crate) async fn trace(&mut self, id: Uuid) -> Result<Trace> {
        let consistency = self.consistency;
        let tracing = self.tracing;
        // Reading the trace is not itself traced, and reads one replica.
        self.consistency = Consistency::One as u16;
        self.tracing = false;
        let r = self.read_trace(id).await;
        self.consistency = consistency;
        self.tracing = tracing;
        r
    }

    async fn read_trace(&mut self, id: Uuid) -> Result<Trace> {
        let mut wait = Duration::from_millis(10);
        let mut waited = Duration::ZERO;
        loop {
            let mut t = Trace {
                id,
                coordinator: None,
                request: String::new(),
                parameters: Vec::new(),
                started_at: None,
                duration: None,
                events: Vec::new(),
            };
            let mut found = false;
            self.for_each(SESSION_CQL, &(id,), |row| {
                found = true;
                t.coordinator = row.get(0)?;
                t.request = row.get::<Option<String>, _>(1)?.unwrap_or_default();
                if let Some(m) = row.get::<Option<Map<'_, &str, &str>>, _>(2)? {
                    for kv in m {
                        let (k, v) = kv?;
                        t.parameters.push((k.into(), v.into()));
                    }
                }
                t.started_at = row.get(3)?;
                t.duration = row.get::<Option<i32>, _>(4)?.map(|us| Duration::from_micros(us.max(0) as u64));
                Ok(())
            })
            .await?;
            if found && t.duration.is_some() || waited >= TRACE_WAIT {
                if !found {
                    return Err(Error::NoRows);
                }
                self.for_each(EVENTS_CQL, &(id,), |row| {
                    t.events.push(TraceEvent {
                        time: row.get(0)?,
                        source: row.get(1)?,
                        activity: row.get::<Option<String>, _>(2)?.unwrap_or_default(),
                        thread: row.get::<Option<String>, _>(3)?.unwrap_or_default(),
                        elapsed: row.get::<Option<i32>, _>(4)?.map(|us| Duration::from_micros(us.max(0) as u64)),
                    });
                    Ok(())
                })
                .await?;
                return Ok(t);
            }
            S::sleep(wait).await;
            waited += wait;
            wait = (wait * 2).min(Duration::from_millis(250));
        }
    }
}
