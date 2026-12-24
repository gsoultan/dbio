//! The shape every dbio change data capture source shares.
//!
//! Each driver reads its database's own change log natively: PostgreSQL's
//! logical replication, MySQL's binlog, MongoDB's change streams and so on.
//! What they hand over has one shape, so a program that copies changes out of
//! more than one database reads them the same way:
//!
//! - a change is an [`Op`] on a [`Table`], with the row before and after as
//!   far as the source sends them, read in place from the connection's
//!   buffer as the driver's own row type reads a query's columns;
//! - a source says when a transaction ends, with the position that resumes
//!   after it. A position is the driver's own type (a PostgreSQL LSN, a
//!   binlog file and offset, a resume token), and implements [`Position`]:
//!   it prints as text to store anywhere and parses back from it.
//! - a source whose server holds the log back for the reader, as a
//!   PostgreSQL slot does, has an `ack`: until a position is acknowledged, a
//!   restart reads again from the last one that was.
//!
//! The loop is the same for every source:
//!
//! ```text
//! loop {
//!     match src.next()? {
//!         Event::Change(ch) => apply(ch.op(), ch.table(), ...)?,
//!         Event::Commit(c) => { save(c.position()); src.ack(c.position()); }
//!         _ => {}
//!     }
//! }
//! ```
//!
//! Once a source is warm (each table seen once), reading a change allocates
//! nothing.

use std::fmt;

pub mod poll;

/// What a change did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    /// Added the row after.
    Insert,
    /// Changed the row before into the row after. The row before is as much
    /// of the old row as the source sends: all of it, only its key, or
    /// nothing.
    Update,
    /// Removed the row before, or the row with that key.
    Delete,
    /// Swapped a whole row or document for the one after, as MongoDB's
    /// replace does.
    Replace,
    /// Emptied the table.
    Truncate,
    /// Changed a table's definition, or dropped or renamed it.
    Ddl,
}

impl Op {
    /// The operation's name in capitals, as SQL spells it.
    pub const fn as_str(self) -> &'static str {
        match self {
            Op::Insert => "INSERT",
            Op::Update => "UPDATE",
            Op::Delete => "DELETE",
            Op::Replace => "REPLACE",
            Op::Truncate => "TRUNCATE",
            Op::Ddl => "DDL",
        }
    }
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a change was made to. `schema` is empty where the database has no
/// schemas (MySQL's database is `database`); for MongoDB `table` is the
/// collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct Table<'a> {
    /// The database, where the source names it.
    pub database: &'a str,
    /// The schema or namespace, where the database has one.
    pub schema: &'a str,
    /// The table or collection.
    pub table: &'a str,
}

impl fmt::Display for Table<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for part in [self.database, self.schema] {
            if !part.is_empty() {
                f.write_str(part)?;
                f.write_str(".")?;
            }
        }
        f.write_str(self.table)
    }
}

/// Where a source has got to: what to store, and what to give back to the
/// same kind of source to resume after it. It prints as text with
/// `Display` and parses back with `FromStr`, so it can be kept anywhere;
/// only the kind of source that gave it can read it.
pub trait Position: fmt::Display + std::str::FromStr {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(Op::Insert.to_string(), "INSERT");
        assert_eq!(Op::Ddl.as_str(), "DDL");
        let t = Table { database: "", schema: "public", table: "users" };
        assert_eq!(t.to_string(), "public.users");
        let t = Table { database: "app", schema: "", table: "users" };
        assert_eq!(t.to_string(), "app.users");
    }
}
