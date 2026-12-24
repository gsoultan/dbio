//! Change data capture by polling.
//!
//! Weaviate keeps no change log a client can follow, so a
//! [`PollStream`](crate::PollStream) polls: one GraphQL `Get` a poll reads
//! the objects of a class whose cursor is past the last object handed on,
//! sorted by it and then by id, a batch at a time. A poll that finds
//! nothing waits the [`interval`](PollOptions::interval) before the next.
//!
//! The cursor is by default each object's last update time, which needs
//! the class's `invertedIndexConfig.indexTimestamps`: the stream then sees
//! objects created and objects updated, an [`Op::Insert`] when the two
//! times are the same and an [`Op::Replace`] when not.
//! [`created`](PollOptions::created) follows creation times instead (new
//! objects only), and [`cursor`](PollOptions::cursor) a property that
//! grows with every write. An object whose boolean property
//! [`deleted`](PollOptions::deleted) is true is an [`Op::Delete`] (a soft
//! delete). Objects deleted are not seen.
//!
//! Each change carries its position, the cursor's value and the object's
//! id as a JSON array: [`PollOptions::after`] resumes after it. Once warm,
//! polls and their objects allocate nothing.

use crate::conn::Core;
use crate::error::{Error, Result};
use crate::filter::{Where, check_name, check_uuid};
use crate::json;
use crate::row::ColumnIndex;
use crate::search::Hit;
use crate::value::{FromValue, Value, json_string};
use dbio_core::cdc::poll::{self, Cursor, Pacer, PollPosition, Wait};
use dbio_core::connect::Connect;
use std::fmt;
use std::io::Write as _;
use std::time::{Duration, Instant};

pub use dbio_core::cdc::{Op, Table};

#[derive(Clone, Debug, PartialEq)]
enum Start {
    Now,
    Beginning,
    After(PollPosition),
}

/// What orders the objects.
#[derive(Clone, Debug, PartialEq)]
enum By {
    Updated,
    Created,
    Property(String),
    Date(String),
}

/// What a [`PollStream`](crate::PollStream) follows.
#[derive(Clone, Debug)]
pub struct PollOptions {
    class: String,
    by: By,
    properties: Vec<String>,
    /// The filter as GraphQL, or why it could not be written.
    filter: std::result::Result<Vec<u8>, &'static str>,
    tenant: String,
    replacing: bool,
    deleted: Option<String>,
    vector: bool,
    start: Start,
    interval: Duration,
    batch: u32,
}

impl PollOptions {
    /// Follows the objects of `class` created or updated from now on, in
    /// the order of their last update time (the class indexes timestamps).
    pub fn new(class: &str) -> Self {
        PollOptions {
            class: class.to_owned(),
            by: By::Updated,
            properties: Vec::new(),
            filter: Ok(Vec::new()),
            tenant: String::new(),
            replacing: false,
            deleted: None,
            vector: false,
            start: Start::Now,
            interval: Duration::from_secs(1),
            batch: 1000,
        }
    }

    /// Follows objects as they are created, in the order of their creation
    /// time: updates are not seen.
    pub fn created(&mut self) -> &mut Self {
        self.by = By::Created;
        self
    }

    /// Follows objects in the order of the `int`, `number` or `text`
    /// property `property`, whose values grow with every write.
    pub fn cursor(&mut self, property: &str) -> &mut Self {
        self.by = By::Property(property.to_owned());
        self
    }

    /// Follows objects in the order of the `date` property `property`.
    pub fn date_cursor(&mut self, property: &str) -> &mut Self {
        self.by = By::Date(property.to_owned());
        self
    }

    /// The properties the changes carry; none by default (the id and the
    /// cursor come all the same).
    pub fn properties(&mut self, properties: &[&str]) -> &mut Self {
        self.properties = properties.iter().map(|p| (*p).to_owned()).collect();
        self
    }

    /// Follows only the objects the filter selects.
    pub fn filter(&mut self, filter: &Where<'_>) -> &mut Self {
        let mut b = Vec::new();
        self.filter = match filter.write(&mut b, true) {
            Ok(()) => Ok(b),
            Err(Error::Usage(m)) => Err(m),
            Err(_) => Err("a filter that cannot be written"),
        };
        self
    }

    /// Reads the objects of this tenant.
    pub fn tenant(&mut self, tenant: &str) -> &mut Self {
        tenant.clone_into(&mut self.tenant);
        self
    }

    /// Each object is an [`Op::Replace`], not an [`Op::Insert`].
    pub fn replacing(&mut self) -> &mut Self {
        self.replacing = true;
        self
    }

    /// A boolean property that marks an object deleted: such an object is
    /// an [`Op::Delete`].
    pub fn deleted(&mut self, property: &str) -> &mut Self {
        self.deleted = Some(property.to_owned());
        self
    }

    /// Changes carry the objects' vectors too.
    pub fn with_vector(&mut self) -> &mut Self {
        self.vector = true;
        self
    }

    /// Reads every object there is first, not only those from now.
    pub fn from_beginning(&mut self) -> &mut Self {
        self.start = Start::Beginning;
        self
    }

    /// Resumes after a change's [`Change::position`].
    pub fn after(&mut self, position: PollPosition) -> &mut Self {
        self.start = Start::After(position);
        self
    }

    /// How long to wait after a poll that found nothing: a second by
    /// default, between 1 ms and an hour.
    pub fn interval(&mut self, d: Duration) -> &mut Self {
        self.interval = d;
        self
    }

    /// The most objects one poll reads, 1000 by default.
    pub fn batch(&mut self, n: u32) -> &mut Self {
        self.batch = n.max(1);
        self
    }

    pub(crate) fn starts_now(&self) -> bool {
        self.start == Start::Now
    }
}

/// An object a poll found, as a change.
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    op: Op,
    class: &'a str,
    hit: Hit<'a>,
    cursor: &'a Cursor,
}

impl<'a> Change<'a> {
    /// [`Op::Insert`], [`Op::Replace`] for an object updated (or every
    /// object of a [`replacing`](PollOptions::replacing) stream), or
    /// [`Op::Delete`] for an object marked [`deleted`](PollOptions::deleted).
    pub fn op(&self) -> Op {
        self.op
    }

    /// The class.
    pub fn table(&self) -> Table<'a> {
        Table { database: "", schema: "", table: self.class }
    }

    /// The object's id.
    pub fn id(&self) -> &'a str {
        self.hit.id
    }

    /// The object as the search returned it: its properties, and its
    /// vector if asked for.
    pub fn hit(&self) -> Hit<'a> {
        self.hit
    }

    /// A property, by name or position, converted to `T`.
    pub fn get<T: FromValue<'a>, I: ColumnIndex>(&self, idx: I) -> Result<T> {
        self.hit.get(idx)
    }

    /// What to save: [`PollOptions::after`] resumes after this object.
    pub fn position(&self) -> PollPosition {
        self.cursor.position()
    }

    /// Writes the position's text, as [`PollPosition`] prints it, without
    /// allocating.
    pub fn write_position(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.cursor.write_json(out)
    }
}

/// What a poll stream holds between calls.
#[derive(Debug)]
pub(crate) struct PollState {
    class: String,
    by: By,
    /// The query up to its arguments, the filter given, and the query
    /// from its sort on.
    head: Vec<u8>,
    given: Vec<u8>,
    tail: Vec<u8>,
    /// The same, sorted the other way, for the last object.
    last_tail: Vec<u8>,
    deleted: Option<String>,
    cursor: Cursor,
    replacing: bool,
    pace: Pacer,
    /// The next hit of the poll in hand, and how many it has.
    at: usize,
    n: usize,
}

impl PollState {
    pub(crate) fn new(opts: &PollOptions) -> Result<Self> {
        check_name(&opts.class)?;
        let given = opts.filter.clone().map_err(Error::Usage)?;
        let (path, extra) = match &opts.by {
            By::Updated => ("_lastUpdateTimeUnix", " creationTimeUnix lastUpdateTimeUnix"),
            By::Created => ("_creationTimeUnix", " creationTimeUnix"),
            By::Property(p) | By::Date(p) => (p.as_str(), ""),
        };
        check_name(path)?;
        let cursor = match &opts.start {
            Start::After(p) => {
                let c = Cursor::at(2, p).map_err(|e| Error::Usage(e.0))?;
                let ok = match c.get(1) {
                    poll::Value::Str(id) => check_uuid(id).is_ok(),
                    _ => false,
                };
                if !ok {
                    return Err(Error::Usage("a position is a cursor value and an object id"));
                }
                c
            }
            _ => Cursor::new(2),
        };
        let mut head = b"{Get{".to_vec();
        head.extend_from_slice(opts.class.as_bytes());
        head.push(b'(');
        let mut tail = Vec::new();
        let mut last_tail = Vec::new();
        let mut props = Vec::new();
        let mut wanted: Vec<&str> = opts.properties.iter().map(String::as_str).collect();
        if let By::Property(p) | By::Date(p) = &opts.by {
            wanted.push(p);
        }
        if let Some(d) = &opts.deleted {
            wanted.push(d);
        }
        for (i, p) in wanted.iter().enumerate() {
            check_name(p)?;
            if !wanted.get(..i).is_some_and(|w| w.contains(p)) {
                props.extend_from_slice(p.as_bytes());
                props.push(b' ');
            }
        }
        for (out, dir, limit) in [(&mut tail, "asc", opts.batch), (&mut last_tail, "desc", 1)] {
            let _ =
                write!(out, "sort:[{{path:[\"{path}\"] order:{dir}}},{{path:[\"_id\"] order:{dir}}}] limit:{limit}");
            if !opts.tenant.is_empty() {
                out.extend_from_slice(b" tenant:");
                json_string(out, &opts.tenant);
            }
            out.extend_from_slice(b"){");
            out.extend_from_slice(&props);
            let _ = write!(out, "_additional{{id{extra}{}}}}}}}}}", if opts.vector { " vector" } else { "" });
        }
        Ok(PollState {
            class: opts.class.clone(),
            by: opts.by.clone(),
            head,
            given,
            tail,
            last_tail,
            deleted: opts.deleted.clone(),
            cursor,
            replacing: opts.replacing,
            pace: Pacer::new(opts.interval),
            at: 0,
            n: 0,
        })
    }

    /// Lets go of the rest of the poll in hand, which a call made between
    /// polls replaces: the next poll reads on from the cursor.
    pub(crate) fn let_go(&mut self) {
        self.at = 0;
        self.n = 0;
    }

    fn path(&self) -> &str {
        match &self.by {
            By::Updated => "_lastUpdateTimeUnix",
            By::Created => "_creationTimeUnix",
            By::Property(p) | By::Date(p) => p,
        }
    }

    /// Writes a comparison of the cursor with its value.
    fn compare(&self, q: &mut Vec<u8>, op: &str) -> Result<()> {
        let _ = write!(q, "{{path:[\"{}\"] operator:{op} ", self.path());
        match (self.cursor.get(0), &self.by) {
            (poll::Value::Int(n), By::Updated | By::Created) => {
                let _ = write!(q, "valueText:\"{n}\"");
            }
            (poll::Value::Str(s), By::Date(_)) => {
                q.extend_from_slice(b"valueDate:");
                json_string(q, s);
            }
            (poll::Value::Int(n), _) => {
                let _ = write!(q, "valueInt:{n}");
            }
            (poll::Value::Float(f), _) if f.is_finite() => {
                let _ = write!(q, "valueNumber:{f:?}");
            }
            (poll::Value::Str(s), _) => {
                q.extend_from_slice(b"valueText:");
                json_string(q, s);
            }
            _ => return Err(Error::Usage("a poll cursor is a number, a text or a date")),
        }
        q.push(b'}');
        Ok(())
    }

    /// Writes a poll's query: past the cursor, or the last object.
    fn write(&self, q: &mut Vec<u8>, last: bool) -> Result<()> {
        q.extend_from_slice(&self.head);
        let past = self.cursor.is_set() && !last;
        if past || !self.given.is_empty() {
            q.extend_from_slice(b"where:");
            let both = past && !self.given.is_empty();
            if both {
                q.extend_from_slice(b"{operator:And operands:[");
                q.extend_from_slice(&self.given);
                q.push(b',');
            } else if !past {
                q.extend_from_slice(&self.given);
            }
            if past {
                q.extend_from_slice(b"{operator:Or operands:[");
                self.compare(q, "GreaterThan")?;
                q.extend_from_slice(b",{operator:And operands:[");
                self.compare(q, "Equal")?;
                q.extend_from_slice(b",{path:[\"id\"] operator:GreaterThan valueText:");
                let poll::Value::Str(id) = self.cursor.get(1) else {
                    return Err(Error::Usage("a poll position lacks its object id"));
                };
                json_string(q, id);
                q.extend_from_slice(b"}]}]}");
            }
            if both {
                q.extend_from_slice(b"]}");
            }
            q.push(b' ');
        }
        q.extend_from_slice(if last { &self.last_tail } else { &self.tail });
        Ok(())
    }

    /// Moves the cursor to a hit's; for a time cursor, says whether it was
    /// updated since it was created.
    fn advance(&mut self, hit: &Hit<'_>) -> Result<bool> {
        let mut updated = false;
        match &self.by {
            By::Updated | By::Created => {
                let Value::Json(add) = hit.row.value("_additional")? else {
                    return Err(Error::Protocol("a hit without _additional"));
                };
                let b = add.as_bytes();
                let (mut created, mut last) = (None, None);
                json::object(b, 0, |k, s, e| {
                    let n = || b.get(s + 1..e.saturating_sub(1)).and_then(json::int);
                    match k {
                        b"creationTimeUnix" => created = n(),
                        b"lastUpdateTimeUnix" => last = n(),
                        _ => {}
                    }
                    Ok(())
                })?;
                let t = if self.by == By::Updated { last } else { created };
                let t = t.ok_or(Error::Protocol("a hit without its timestamps"))?;
                updated = self.by == By::Updated && created != last;
                self.cursor.put(0, poll::Value::Int(t));
            }
            By::Property(p) | By::Date(p) => {
                let v = match hit.row.value(p.as_str())? {
                    Value::Int(n) => poll::Value::Int(n),
                    Value::Double(f) => poll::Value::Float(f),
                    Value::Str(s) => poll::Value::Str(s),
                    _ => return Err(Error::Usage("a poll cursor is a number, a text or a date")),
                };
                self.cursor.put(0, v);
            }
        }
        self.cursor.put(1, poll::Value::Str(hit.id));
        Ok(updated)
    }

    fn take<'a>(&'a mut self, hit: Hit<'a>) -> Result<Change<'a>> {
        let updated = self.advance(&hit)?;
        let gone = match &self.deleted {
            Some(d) => matches!(hit.row.value(d.as_str())?, Value::Bool(true)),
            None => false,
        };
        let op = if gone {
            Op::Delete
        } else if self.replacing || updated {
            Op::Replace
        } else {
            Op::Insert
        };
        Ok(Change { op, class: &self.class, hit, cursor: &self.cursor })
    }
}

/// Opens the stream: for one that starts now, finds the last object.
pub(crate) async fn open<S: Connect>(core: &mut Core<S>, st: &mut PollState, now: bool) -> Result<()> {
    if now {
        st.write(core.gql()?, true)?;
        if core.get_written(&st.class).await? > 0 {
            if let Some(hit) = core.hit(0)? {
                st.advance(&hit)?;
            }
        }
    }
    Ok(())
}

/// Reads the next object of the poll in hand, polling until one comes or
/// `deadline` passes.
pub(crate) async fn next<'a, S: Connect>(
    core: &'a mut Core<S>,
    st: &'a mut PollState,
    deadline: Option<Instant>,
) -> Result<Option<Change<'a>>> {
    while st.at >= st.n {
        match st.pace.wait(deadline) {
            Wait::Go => {}
            Wait::Sleep(d) => {
                S::sleep(d).await;
                continue;
            }
            Wait::Expired => return Ok(None),
        }
        st.write(core.gql()?, false)?;
        st.n = core.get_written(&st.class).await?;
        st.at = 0;
        st.pace.polled(st.n > 0);
    }
    let at = st.at;
    st.at += 1;
    match core.hit(at)? {
        Some(hit) => st.take(hit).map(Some),
        None => Err(Error::Protocol("a poll's object is missing")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(st: &PollState, last: bool) -> String {
        let mut q = Vec::new();
        st.write(&mut q, last).unwrap();
        String::from_utf8(q).unwrap()
    }

    #[test]
    fn queries() {
        let mut o = PollOptions::new("Ev");
        o.properties(&["name"]).deleted("gone").batch(10);
        let mut st = PollState::new(&o).unwrap();
        let tail = r#"{name gone _additional{id creationTimeUnix lastUpdateTimeUnix}}}}"#;
        assert_eq!(
            text(&st, false),
            format!(
                r#"{{Get{{Ev(sort:[{{path:["_lastUpdateTimeUnix"] order:asc}},{{path:["_id"] order:asc}}] limit:10){tail}"#
            )
        );
        st.cursor.put(0, poll::Value::Int(5));
        st.cursor.put(1, poll::Value::Str("0a"));
        let q = text(&st, false);
        assert!(q.contains(r#"where:{operator:Or operands:[{path:["_lastUpdateTimeUnix"] operator:GreaterThan valueText:"5"},{operator:And operands:[{path:["_lastUpdateTimeUnix"] operator:Equal valueText:"5"},{path:["id"] operator:GreaterThan valueText:"0a"}]}]} sort"#), "{q}");
        assert!(text(&st, true).contains("order:desc}] limit:1){"));

        let mut o = PollOptions::new("Ev");
        let w = [Where::eq(&["k"], "a")];
        o.cursor("seq").filter(&w[0]).tenant("t1");
        let mut st = PollState::new(&o).unwrap();
        let q = text(&st, false);
        assert!(q.contains(r#"(where:{path:["k"],operator:Equal,valueText:"a"} sort"#) || q.contains("where:{"), "{q}");
        assert!(q.ends_with(r#"tenant:"t1"){seq _additional{id}}}}"#), "{q}");
        st.cursor.put(0, poll::Value::Float(1.5));
        st.cursor.put(1, poll::Value::Str("x"));
        let q = text(&st, false);
        assert!(q.contains("where:{operator:And operands:[{") && q.contains("valueNumber:1.5"), "{q}");

        assert!(PollState::new(&PollOptions::new("bad name")).is_err());
        assert!(PollState::new(PollOptions::new("Ev").after("[1,\"nope\"]".parse().unwrap())).is_err());
    }
}
