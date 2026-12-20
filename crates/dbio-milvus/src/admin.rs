//! Users, roles and privileges: what the server answers, read where it
//! lies.

use crate::error::Result;
use crate::proto::{self, Fields};

/// A privilege granted to a role on an object, as sent to grant or revoke
/// it and as read back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Grant<'a> {
    /// The role.
    pub role: &'a str,
    /// The object type: `Global`, `Collection` or `User`.
    pub object: &'a str,
    /// The object's name, such as a collection's; `*` is all of them.
    pub object_name: &'a str,
    /// The privilege, such as `Search`, `Query`, `Insert` or `*`.
    pub privilege: &'a str,
    /// The database; empty is the default.
    pub db: &'a str,
    /// Who granted it (read back only).
    pub grantor: &'a str,
}

fn named(b: &mut Vec<u8>, field: u32, name: &str) -> Result<()> {
    proto::message(b, field, |b| {
        proto::bytes(b, 1, name.as_bytes());
        Ok(())
    })
}

/// The `name` of a `RoleEntity` or the like.
fn name_of(b: &[u8]) -> Result<&str> {
    match Fields::new(b).find(1)? {
        Some(v) => v.str(),
        None => Ok(""),
    }
}

impl<'a> Grant<'a> {
    /// Writes a `GrantEntity`.
    pub(crate) fn write(&self, b: &mut Vec<u8>) -> Result<()> {
        if !self.role.is_empty() {
            named(b, 1, self.role)?;
        }
        if !self.object.is_empty() {
            named(b, 2, self.object)?;
        }
        if !self.object_name.is_empty() {
            proto::bytes(b, 3, self.object_name.as_bytes());
        }
        if !self.privilege.is_empty() {
            proto::message(b, 4, |b| named(b, 2, self.privilege))?;
        }
        if !self.db.is_empty() {
            proto::bytes(b, 5, self.db.as_bytes());
        }
        Ok(())
    }

    /// Reads a `GrantEntity`.
    fn read(b: &'a [u8]) -> Result<Self> {
        let mut g = Grant::default();
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => g.role = name_of(v.bytes()?)?,
                2 => g.object = name_of(v.bytes()?)?,
                3 => g.object_name = v.str()?,
                4 => {
                    let mut f = Fields::new(v.bytes()?);
                    while let Some((n, v)) = f.next()? {
                        match n {
                            1 => g.grantor = name_of(v.bytes()?)?,
                            2 => g.privilege = name_of(v.bytes()?)?,
                            _ => {}
                        }
                    }
                }
                5 => g.db = v.str()?,
                _ => {}
            }
        }
        Ok(g)
    }
}

/// The grants of a `SelectGrant`, read where they lie.
#[derive(Debug)]
pub struct Grants<'a> {
    fields: Fields<'a>,
}

impl<'a> Grants<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        Grants { fields: Fields::new(b) }
    }

    /// The next grant.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Grant<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 2 {
                return Grant::read(v.bytes()?).map(Some);
            }
        }
        Ok(None)
    }
}

/// A role and its users, or a user and its roles.
#[derive(Debug)]
pub struct Member<'a> {
    /// The role's or the user's name.
    pub name: &'a str,
    fields: Fields<'a>,
}

impl<'a> Member<'a> {
    /// The next user of the role, or role of the user.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<&'a str>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 2 {
                return name_of(v.bytes()?).map(Some);
            }
        }
        Ok(None)
    }
}

/// The answer of `SelectRole` or `SelectUser`, read where it lies.
#[derive(Debug)]
pub struct Members<'a> {
    fields: Fields<'a>,
}

impl<'a> Members<'a> {
    pub(crate) fn new(b: &'a [u8]) -> Self {
        Members { fields: Fields::new(b) }
    }

    /// The next role with its users, or user with its roles.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Member<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == 2 {
                let b = v.bytes()?;
                let name = match Fields::new(b).find(1)? {
                    Some(e) => name_of(e.bytes()?)?,
                    None => "",
                };
                return Ok(Some(Member { name, fields: Fields::new(b) }));
            }
        }
        Ok(None)
    }
}
