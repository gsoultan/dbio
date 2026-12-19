//! Traversals as bytecode: the steps of a traversal sent as data, the way
//! TinkerPop's own language variants send them, rather than as a script
//! the server compiles.

use crate::error::{Error, Result};
use crate::graphson::ToValue;
use crate::json::write_str;

/// A traversal's steps, written as GraphSON bytecode as they are added.
///
/// ```no_run
/// use dbio_gremlin::{Bytecode, Conn, P};
///
/// let mut conn = Conn::connect("gremlin://localhost:8182/gremlin")?;
/// let mut t = Bytecode::new();
/// t.step("V", &[]).step("has", &[&"person", &"age", &P::gt(&30)]).step("values", &[&"name"]);
/// let names: Vec<String> = conn.traverse_all(&t)?;
/// # Ok::<(), dbio_gremlin::Error>(())
/// ```
///
/// A `Bytecode` is also a value: passed as a step's argument it is an
/// anonymous traversal (`__.out("knows")`). [`Bytecode::clear`] keeps the
/// buffers, so a traversal rebuilt for each request allocates nothing once
/// they have grown.
#[derive(Clone, Default)]
pub struct Bytecode {
    /// The steps, each a JSON array, comma-separated.
    steps: Vec<u8>,
    /// The source's instructions (`withStrategies`, `tx`, ...), the same way.
    sources: Vec<u8>,
    /// The first argument that could not be written.
    bad: Option<&'static str>,
}

impl std::fmt::Debug for Bytecode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bytecode")
            .field("step", &String::from_utf8_lossy(&self.steps))
            .field("source", &String::from_utf8_lossy(&self.sources))
            .finish()
    }
}

impl Bytecode {
    /// An empty traversal.
    pub fn new() -> Self {
        Self::default()
    }

    /// Forgets the steps, keeping the buffers.
    pub fn clear(&mut self) -> &mut Self {
        self.steps.clear();
        self.sources.clear();
        self.bad = None;
        self
    }

    /// Adds a step: `step("has", &[&"name", &"marko"])` is
    /// `.has("name", "marko")`.
    pub fn step(&mut self, op: &str, args: &[&dyn ToValue]) -> &mut Self {
        if let Err(e) = instruction(&mut self.steps, op, args) {
            self.fail(e);
        }
        self
    }

    /// Adds an instruction to the traversal source: `source("withSideEffect",
    /// &[&"x", &1])` is `g.withSideEffect("x", 1)`.
    pub fn source(&mut self, op: &str, args: &[&dyn ToValue]) -> &mut Self {
        if let Err(e) = instruction(&mut self.sources, op, args) {
            self.fail(e);
        }
        self
    }

    /// Whether it has no steps and no source instructions.
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty() && self.sources.is_empty()
    }

    fn fail(&mut self, e: Error) {
        if self.bad.is_none() {
            self.bad = Some(match e {
                Error::Usage(m) => m,
                _ => "a step argument that cannot be written",
            });
        }
    }

    /// The error of the first argument that could not be written.
    pub(crate) fn check(&self) -> Result<()> {
        match self.bad {
            Some(m) => Err(Error::Usage(m)),
            None if self.steps.is_empty() && self.sources.is_empty() => Err(Error::Usage("a traversal with no steps")),
            None => Ok(()),
        }
    }

    /// The bytecode for a transaction's end: `tx().commit()` or
    /// `tx().rollback()`.
    pub(crate) fn write_tx(out: &mut Vec<u8>, what: &str) {
        out.extend_from_slice(b"{\"@type\":\"g:Bytecode\",\"@value\":{\"source\":[[\"tx\",");
        write_str(out, what);
        out.extend_from_slice(b"]]}}");
    }
}

/// `["op",arg,...]`, after a comma if `out` has one before it.
fn instruction(out: &mut Vec<u8>, op: &str, args: &[&dyn ToValue]) -> Result<()> {
    let mark = out.len();
    if !out.is_empty() {
        out.push(b',');
    }
    out.push(b'[');
    write_str(out, op);
    for a in args {
        out.push(b',');
        if let Err(e) = a.to_value(out) {
            out.truncate(mark);
            return Err(e);
        }
    }
    out.push(b']');
    Ok(())
}

impl ToValue for Bytecode {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        if let Some(m) = self.bad {
            return Err(Error::Usage(m));
        }
        out.extend_from_slice(b"{\"@type\":\"g:Bytecode\",\"@value\":{\"step\":[");
        out.extend_from_slice(&self.steps);
        out.push(b']');
        if !self.sources.is_empty() {
            out.extend_from_slice(b",\"source\":[");
            out.extend_from_slice(&self.sources);
            out.push(b']');
        }
        out.extend_from_slice(b"}}");
        Ok(())
    }
}

/// One of TinkerPop's enums, as a step's argument: `Enum::t("label")` is
/// `T.label`, `Enum::order("desc")` is `Order.desc`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Enum<'a> {
    kind: &'a str,
    value: &'a str,
}

macro_rules! enum_kinds {
    ($($(#[$m:meta])* $f:ident = $t:literal;)+) => {
        impl<'a> Enum<'a> {
            /// An enum value of any GraphSON type: `Enum::new("g:T", "id")`.
            pub const fn new(kind: &'a str, value: &'a str) -> Self {
                Self { kind, value }
            }
            $(
                $(#[$m])*
                pub const fn $f(value: &'a str) -> Self {
                    Self { kind: $t, value }
                }
            )+
        }
    };
}

enum_kinds! {
    /// `T`: `id`, `label`, `key`, `value`.
    t = "g:T";
    /// `Order`: `asc`, `desc`, `shuffle`.
    order = "g:Order";
    /// `Direction`: `OUT`, `IN`, `BOTH`.
    direction = "g:Direction";
    /// `Column`: `keys`, `values`.
    column = "g:Column";
    /// `Scope`: `local`, `global`.
    scope = "g:Scope";
    /// `Pop`: `first`, `last`, `all`, `mixed`.
    pop = "g:Pop";
    /// `Cardinality`: `single`, `list`, `set`.
    cardinality = "g:Cardinality";
    /// `Operator`: `sum`, `min`, `max`, `assign`, `addAll`, ...
    operator = "g:Operator";
    /// `Pick`: `any`, `none`.
    pick = "g:Pick";
    /// `Barrier`: `normSack`.
    barrier = "g:Barrier";
    /// `Merge`: `onCreate`, `onMatch`, `outV`, `inV`.
    merge = "g:Merge";
    /// `DT`: `second`, `minute`, `hour`, `day`.
    dt = "g:DT";
}

impl ToValue for Enum<'_> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(b"{\"@type\":");
        write_str(out, self.kind);
        out.extend_from_slice(b",\"@value\":");
        write_str(out, self.value);
        out.push(b'}');
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Operand<'a> {
    One(&'a dyn ToValue),
    Two(&'a dyn ToValue, &'a dyn ToValue),
}

/// A predicate, as a step's argument: `P::gt(&30)`, `P::within(&["a", "b"])`,
/// `P::between(&1, &9)`, or a text predicate such as
/// `P::starting_with(&"ma")`. [`P::and`] and [`P::or`] join two.
#[derive(Clone, Copy)]
pub struct P<'a> {
    text: bool,
    predicate: &'a str,
    operand: Operand<'a>,
}

impl std::fmt::Debug for P<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("P").field("predicate", &self.predicate).finish_non_exhaustive()
    }
}

macro_rules! predicates {
    ($text:literal; $($(#[$m:meta])* $f:ident = $p:literal;)+) => {
        $(
            $(#[$m])*
            pub const fn $f(value: &'a dyn ToValue) -> Self {
                Self { text: $text, predicate: $p, operand: Operand::One(value) }
            }
        )+
    };
}

impl<'a> P<'a> {
    predicates! { false;
        /// Equal to.
        eq = "eq";
        /// Not equal to.
        neq = "neq";
        /// Greater than.
        gt = "gt";
        /// Greater than or equal to.
        gte = "gte";
        /// Less than.
        lt = "lt";
        /// Less than or equal to.
        lte = "lte";
        /// One of a list's values.
        within = "within";
        /// None of a list's values.
        without = "without";
        /// Not the predicate given.
        not = "not";
    }

    predicates! { true;
        /// A string that contains the value.
        containing = "containing";
        /// A string that does not contain the value.
        not_containing = "notContaining";
        /// A string that starts with the value.
        starting_with = "startingWith";
        /// A string that does not start with the value.
        not_starting_with = "notStartingWith";
        /// A string that ends with the value.
        ending_with = "endingWith";
        /// A string that does not end with the value.
        not_ending_with = "notEndingWith";
        /// A string the regular expression matches.
        regex = "regex";
        /// A string the regular expression does not match.
        not_regex = "notRegex";
    }

    /// At least `low` and less than `high`.
    pub const fn between(low: &'a dyn ToValue, high: &'a dyn ToValue) -> Self {
        Self { text: false, predicate: "between", operand: Operand::Two(low, high) }
    }

    /// Greater than `low` and less than `high`.
    pub const fn inside(low: &'a dyn ToValue, high: &'a dyn ToValue) -> Self {
        Self { text: false, predicate: "inside", operand: Operand::Two(low, high) }
    }

    /// Less than `low` or greater than `high`.
    pub const fn outside(low: &'a dyn ToValue, high: &'a dyn ToValue) -> Self {
        Self { text: false, predicate: "outside", operand: Operand::Two(low, high) }
    }

    /// Both predicates.
    pub const fn and(a: &'a P<'a>, b: &'a P<'a>) -> Self {
        Self { text: false, predicate: "and", operand: Operand::Two(a, b) }
    }

    /// Either predicate.
    pub const fn or(a: &'a P<'a>, b: &'a P<'a>) -> Self {
        Self { text: false, predicate: "or", operand: Operand::Two(a, b) }
    }
}

impl ToValue for P<'_> {
    fn to_value(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(if self.text {
            b"{\"@type\":\"g:TextP\",\"@value\":{\"predicate\":".as_slice()
        } else {
            b"{\"@type\":\"g:P\",\"@value\":{\"predicate\":".as_slice()
        });
        write_str(out, self.predicate);
        out.extend_from_slice(b",\"value\":");
        match self.operand {
            Operand::One(v) => v.to_value(out)?,
            Operand::Two(a, b) => {
                // A range's ends are a list; and/or's operands are too.
                if self.predicate == "and" || self.predicate == "or" {
                    out.push(b'[');
                } else {
                    out.extend_from_slice(b"{\"@type\":\"g:List\",\"@value\":[");
                }
                a.to_value(out)?;
                out.push(b',');
                b.to_value(out)?;
                out.extend_from_slice(if self.predicate == "and" || self.predicate == "or" { b"]" } else { b"]}" });
            }
        }
        out.extend_from_slice(b"}}");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(v: &dyn ToValue) -> String {
        let mut out = Vec::new();
        v.to_value(&mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn writes_bytecode() {
        let mut anon = Bytecode::new();
        anon.step("out", &[&"knows"]);
        let mut t = Bytecode::new();
        t.source("withSideEffect", &[&"a", &1i32])
            .step("V", &[])
            .step("has", &[&"person", &"age", &P::between(&20i32, &40i32)])
            .step("where", &[&anon])
            .step("order", &[])
            .step("by", &[&Enum::t("id"), &Enum::order("desc")]);
        assert_eq!(
            json(&t),
            r#"{"@type":"g:Bytecode","@value":{"step":[["V"],["has","person","age",{"@type":"g:P","@value":{"predicate":"between","value":{"@type":"g:List","@value":[{"@type":"g:Int32","@value":20},{"@type":"g:Int32","@value":40}]}}}],["where",{"@type":"g:Bytecode","@value":{"step":[["out","knows"]]}}],["order"],["by",{"@type":"g:T","@value":"id"},{"@type":"g:Order","@value":"desc"}]],"source":[["withSideEffect","a",{"@type":"g:Int32","@value":1}]]}}"#
        );
        let (a, b) = (P::gt(&1i32), P::starting_with(&"x"));
        assert_eq!(
            json(&P::or(&a, &b)),
            r#"{"@type":"g:P","@value":{"predicate":"or","value":[{"@type":"g:P","@value":{"predicate":"gt","value":{"@type":"g:Int32","@value":1}}},{"@type":"g:TextP","@value":{"predicate":"startingWith","value":"x"}}]}}"#
        );
        t.clear();
        assert!(t.check().is_err());
        let mut tx = Vec::new();
        Bytecode::write_tx(&mut tx, "commit");
        assert_eq!(tx, br#"{"@type":"g:Bytecode","@value":{"source":[["tx","commit"]]}}"#);
    }
}
