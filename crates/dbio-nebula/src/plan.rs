//! The plan of an EXPLAIN or a PROFILE, read from the reply.

use crate::error::{Error, Result};
use crate::thrift::{BOOL, I32, I64, LIST, MAP, Reader, STRING, STRUCT};

/// How deep a plan's structs may nest in the reply.
const DEPTH: u32 = 8;

/// The plan of an EXPLAIN or a PROFILE: its nodes, each with its
/// description and, for a PROFILE, what running it took.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// The nodes, in the order the server lists them.
    pub nodes: Vec<PlanNode>,
    /// The format it was asked for: `row`, `dot` or `dot:struct`.
    pub format: String,
    /// How long the optimizer took, in microseconds.
    pub optimize_time_us: i32,
}

impl Plan {
    /// The node with id `id`.
    pub fn node(&self, id: i64) -> Option<&PlanNode> {
        self.nodes.iter().find(|n| n.id == id)
    }
}

/// A node of a [`Plan`]: one executor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanNode {
    /// Its kind, such as `Project` or `GetNeighbors`.
    pub name: String,
    /// Its id in the plan.
    pub id: i64,
    /// The variable it writes.
    pub output_var: String,
    /// What the server says of it, as keys and values (`outputVar`,
    /// `inputVar`, `columns` and the like).
    pub description: Vec<(String, String)>,
    /// What running it took, a PROFILE's: one entry per run of it.
    pub profiles: Vec<Profile>,
    /// For the branches of a select or a loop: whether it is the branch
    /// taken (`then` or the loop's body), and the node of the condition.
    pub branch: Option<(bool, i64)>,
    /// The ids of the nodes it reads from.
    pub dependencies: Vec<i64>,
}

/// What one run of a plan node took.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Profile {
    /// The rows it made.
    pub rows: i64,
    /// Its own time running, in microseconds.
    pub exec_us: i64,
    /// Its time from being scheduled to done, in microseconds.
    pub total_us: i64,
    /// Other figures the executor reports.
    pub other: Vec<(String, String)>,
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

impl Plan {
    /// Reads a PlanDescription from its struct's bytes.
    pub(crate) fn parse(b: &[u8]) -> Result<Plan> {
        let mut r = Reader::new(b);
        let mut p = Plan::default();
        while let Some((kind, id)) = r.field()? {
            match (id, kind) {
                (1, LIST) => {
                    let (e, n) = r.list()?;
                    if n > 0 && e != STRUCT {
                        return Err(Error::Protocol("plan nodes that are not structs"));
                    }
                    p.nodes.reserve(n);
                    for _ in 0..n {
                        p.nodes.push(node(&mut r)?);
                    }
                }
                (3, STRING) => p.format = text(r.bytes()?),
                (4, I32) => p.optimize_time_us = r.i32()?,
                _ => r.skip(kind, 1)?,
            }
        }
        Ok(p)
    }
}

fn node(r: &mut Reader<'_>) -> Result<PlanNode> {
    let mut n = PlanNode::default();
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, STRING) => n.name = text(r.bytes()?),
            (2, I64) => n.id = r.i64()?,
            (3, STRING) => n.output_var = text(r.bytes()?),
            (4, LIST) => {
                let (e, k) = r.list()?;
                for _ in 0..k {
                    if e != STRUCT {
                        r.skip(e, 2)?;
                        continue;
                    }
                    let (mut key, mut value) = (String::new(), String::new());
                    while let Some((kind, id)) = r.field()? {
                        match (id, kind) {
                            (1, STRING) => key = text(r.bytes()?),
                            (2, STRING) => value = text(r.bytes()?),
                            _ => r.skip(kind, DEPTH)?,
                        }
                    }
                    n.description.push((key, value));
                }
            }
            (5, LIST) => {
                let (e, k) = r.list()?;
                for _ in 0..k {
                    if e != STRUCT {
                        r.skip(e, 2)?;
                        continue;
                    }
                    n.profiles.push(profile(r)?);
                }
            }
            (6, STRUCT) => {
                let mut b = (false, 0);
                while let Some((kind, id)) = r.field()? {
                    match (id, kind) {
                        (1, BOOL) => b.0 = r.u8()? != 0,
                        (2, I64) => b.1 = r.i64()?,
                        _ => r.skip(kind, DEPTH)?,
                    }
                }
                n.branch = Some(b);
            }
            (7, LIST) => {
                let (e, k) = r.list()?;
                for _ in 0..k {
                    if e == I64 {
                        n.dependencies.push(r.i64()?);
                    } else {
                        r.skip(e, 2)?;
                    }
                }
            }
            _ => r.skip(kind, 2)?,
        }
    }
    Ok(n)
}

fn profile(r: &mut Reader<'_>) -> Result<Profile> {
    let mut p = Profile::default();
    while let Some((kind, id)) = r.field()? {
        match (id, kind) {
            (1, I64) => p.rows = r.i64()?,
            (2, I64) => p.exec_us = r.i64()?,
            (3, I64) => p.total_us = r.i64()?,
            (4, MAP) => {
                let (k, v, m) = r.map()?;
                for _ in 0..m {
                    if k == STRING && v == STRING {
                        let key = text(r.bytes()?);
                        p.other.push((key, text(r.bytes()?)));
                    } else {
                        r.skip(k, 3)?;
                        r.skip(v, 3)?;
                    }
                }
            }
            _ => r.skip(kind, 3)?,
        }
    }
    Ok(p)
}
