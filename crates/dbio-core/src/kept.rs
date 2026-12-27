//! When a request may go out, or go out again, on a connection kept alive
//! between requests: for the drivers over HTTP.
//!
//! A server closes a connection it has kept idle for long, and the client
//! may only find out by sending the next request on it. The client cannot
//! tell that from a request the server took before it failed, so only a
//! request that changes nothing on the server (not even which page of a
//! cursor is next) is sent again. Before any other, a connection that
//! rested is looked at, with no round trip, and replaced if the server hung
//! up.

use std::io;
use std::time::{Duration, Instant};

/// A connection that rested this long is looked at before a request that
/// cannot be sent twice. Shorter rests are not worth the system calls: no
/// server hangs up so soon.
const LOOK_AFTER: Duration = Duration::from_secs(1);

/// When a kept-alive connection was last used.
#[derive(Debug)]
pub struct Rest(Instant);

impl Rest {
    /// A connection used now.
    #[inline]
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self(Instant::now())
    }

    /// Whether the connection rested long enough to be looked at before a
    /// request that cannot be sent twice.
    #[inline]
    pub fn is_long(&self) -> bool {
        self.0.elapsed() >= LOOK_AFTER
    }
}

/// Whether a request that changes nothing, failed with `e` on a kept-alive
/// connection before any of its answer came, is worth sending again on
/// another: the server hung up. One that ran out of time is not; it would
/// take as long again.
pub fn hung_up(e: &io::Error) -> bool {
    !matches!(e.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock)
}

/// Whether the gRPC method `path` (`/package.Service/Method`) only reads,
/// going by the verbs services name their methods with.
pub fn grpc_reads(path: &[u8]) -> bool {
    const READS: [&[u8]; 18] = [
        b"Get",
        b"List",
        b"Has",
        b"Search",
        b"Hybrid",
        b"Query",
        b"Count",
        b"Scroll",
        b"Describe",
        b"Show",
        b"Select",
        b"Health",
        b"Check",
        b"Recommend",
        b"Discover",
        b"Aggregate",
        b"CollectionExists",
        b"TenantsGet",
    ];
    let method = path.rsplit(|&c| c == b'/').next().unwrap_or_default();
    READS.iter().any(|v| method.starts_with(v))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rests_and_failures() {
        assert!(!Rest::new().is_long());
        let long = Instant::now().checked_sub(LOOK_AFTER).map(Rest);
        assert!(long.is_none_or(|r| r.is_long()));
        assert!(hung_up(&io::ErrorKind::UnexpectedEof.into()));
        assert!(hung_up(&io::ErrorKind::ConnectionReset.into()));
        assert!(!hung_up(&io::ErrorKind::TimedOut.into()));
        for m in ["Get", "Search", "SearchBatch", "TenantsGet", "HasPartition", "QueryGroups"] {
            assert!(grpc_reads(format!("/a.B/{m}").as_bytes()), "{m}");
        }
        for m in ["Insert", "Upsert", "Delete", "CreateIndex", "BatchObjects", "Flush", "", "SetPayload"] {
            assert!(!grpc_reads(format!("/Get.Get/{m}").as_bytes()), "{m}");
        }
    }
}
