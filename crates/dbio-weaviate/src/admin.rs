//! Cross-references, backups, and users and roles (RBAC).

use crate::error::{Error, Result};
use crate::filter::{check_name, check_uuid};
use crate::json;
use crate::result::{Span, start};
use crate::value::json_string;

/// A reference from one object's property to another object.
#[derive(Clone, Copy, Debug, Default)]
pub struct Reference<'a> {
    /// The class of the object the reference is from.
    pub class: &'a str,
    /// Its id.
    pub id: &'a str,
    /// Its reference property.
    pub property: &'a str,
    /// The class of the object referred to.
    pub to_class: &'a str,
    /// Its id.
    pub to_id: &'a str,
    /// The tenant; empty for none.
    pub tenant: &'a str,
}

impl Reference<'_> {
    pub(crate) fn check(&self) -> Result<()> {
        check_name(self.class)?;
        check_uuid(self.id)?;
        check_name(self.property)?;
        check_name(self.to_class)?;
        check_uuid(self.to_id)
    }

    /// `{"beacon":"weaviate://localhost/<to_class>/<to_id>"}`.
    pub(crate) fn write_beacon(&self, b: &mut Vec<u8>) {
        b.extend_from_slice(b"{\"beacon\":\"weaviate://localhost/");
        b.extend_from_slice(self.to_class.as_bytes());
        b.push(b'/');
        b.extend_from_slice(self.to_id.as_bytes());
        b.extend_from_slice(b"\"}");
    }

    /// An item of a reference batch.
    pub(crate) fn write_batch_item(&self, b: &mut Vec<u8>) {
        b.extend_from_slice(b"{\"from\":\"weaviate://localhost/");
        b.extend_from_slice(self.class.as_bytes());
        b.push(b'/');
        b.extend_from_slice(self.id.as_bytes());
        b.push(b'/');
        b.extend_from_slice(self.property.as_bytes());
        b.extend_from_slice(b"\",\"to\":\"weaviate://localhost/");
        b.extend_from_slice(self.to_class.as_bytes());
        b.push(b'/');
        b.extend_from_slice(self.to_id.as_bytes());
        b.push(b'"');
        if !self.tenant.is_empty() {
            b.extend_from_slice(b",\"tenant\":");
            json_string(b, self.tenant);
        }
        b.push(b'}');
    }
}

/// The cross-references a search returns for a reference property, with
/// the properties to read of each object referred to.
#[derive(Clone, Copy, Debug, Default)]
pub struct RefProperty<'a> {
    /// The reference property.
    pub property: &'a str,
    /// The class referred to.
    pub class: &'a str,
    /// Its properties to return.
    pub properties: &'a [&'a str],
}

/// The state of a backup or a restore.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackupState {
    /// Begun.
    Started,
    /// Copying to or from the backend.
    Transferring,
    /// Copied.
    Transferred,
    /// Done.
    Success,
    /// Failed: see the error.
    Failed,
    /// Cancelled.
    Canceled,
}

impl BackupState {
    fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "STARTED" => BackupState::Started,
            "TRANSFERRING" => BackupState::Transferring,
            "TRANSFERRED" => BackupState::Transferred,
            "SUCCESS" => BackupState::Success,
            "FAILED" => BackupState::Failed,
            "CANCELED" | "CANCELLED" => BackupState::Canceled,
            _ => return Err(Error::Protocol("an unknown backup status")),
        })
    }

    /// Whether the backup or restore has ended, well or not.
    pub fn is_done(self) -> bool {
        matches!(self, BackupState::Success | BackupState::Failed | BackupState::Canceled)
    }
}

/// A backup's or a restore's state, borrowed from the response.
#[derive(Clone, Copy, Debug)]
pub struct BackupStatus<'a> {
    /// The backup's id.
    pub id: &'a str,
    /// Its state.
    pub state: BackupState,
    /// Where it is in the backend.
    pub path: &'a str,
    /// Why it failed; empty if it did not.
    pub error: &'a str,
}

/// Reads a backup status; strings with escapes go into `scratch`.
pub(crate) fn backup_status<'a>(b: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<BackupStatus<'a>> {
    scratch.clear();
    let at = start(b)?;
    let (mut id, mut status, mut path, mut error) =
        (Span::default(), Span::default(), Span::default(), Span::default());
    json::object(b, at, |k, s, e| {
        match k {
            b"id" => id = Span::of(b, s, e, scratch)?,
            b"status" => status = Span::of(b, s, e, scratch)?,
            b"path" => path = Span::of(b, s, e, scratch)?,
            b"error" => error = Span::of(b, s, e, scratch)?,
            _ => {}
        }
        Ok(())
    })?;
    let scratch: &'a [u8] = scratch;
    Ok(BackupStatus {
        id: id.get(b, scratch),
        state: BackupState::parse(status.get(b, scratch))?,
        path: path.get(b, scratch),
        error: error.get(b, scratch),
    })
}

/// Checks a backend name, backup id, role name or user id, which go into
/// paths: letters, digits, `-`, `_`, `.` and `@`.
pub(crate) fn check_segment(s: &str) -> Result<()> {
    if !s.is_empty() && s.len() <= 128 && s.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.@".contains(&c)) {
        Ok(())
    } else {
        Err(Error::Usage("a name in a path: letters, digits, -, _, . and @"))
    }
}

/// Reads `{"apikey":"..."}`; an escaped key goes into `scratch`.
pub(crate) fn api_key<'a>(b: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<&'a str> {
    scratch.clear();
    let at = start(b)?;
    let mut key = Span::default();
    json::object(b, at, |k, s, e| {
        if k == b"apikey" {
            key = Span::of(b, s, e, scratch)?;
        }
        Ok(())
    })?;
    if key.is_empty() {
        return Err(Error::Protocol("a response with no API key"));
    }
    let scratch: &'a [u8] = scratch;
    Ok(key.get(b, scratch))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_and_reads() {
        let r = Reference {
            class: "A",
            id: "00000000-0000-0000-0000-000000000001",
            property: "p",
            to_class: "B",
            to_id: "00000000-0000-0000-0000-000000000002",
            tenant: "t\"",
        };
        r.check().unwrap();
        let mut b = Vec::new();
        r.write_batch_item(&mut b);
        assert_eq!(
            std::str::from_utf8(&b).unwrap(),
            r#"{"from":"weaviate://localhost/A/00000000-0000-0000-0000-000000000001/p","to":"weaviate://localhost/B/00000000-0000-0000-0000-000000000002","tenant":"t\""}"#
        );
        assert!(Reference { to_id: "x", ..r }.check().is_err());
        let mut s = Vec::new();
        let st = backup_status(br#"{"id":"b1","status":"FAILED","path":"/x","error":"no \"space\""}"#, &mut s).unwrap();
        assert_eq!((st.id, st.state, st.path, st.error), ("b1", BackupState::Failed, "/x", "no \"space\""));
        assert!(backup_status(br#"{"status":"WHAT"}"#, &mut s).is_err());
        assert_eq!(api_key(br#"{"apikey":"k1"}"#, &mut s).unwrap(), "k1");
        assert!(api_key(b"{}", &mut s).is_err());
        assert!(check_segment("a/b").is_err() && check_segment("").is_err() && check_segment("user@x.io").is_ok());
    }
}
