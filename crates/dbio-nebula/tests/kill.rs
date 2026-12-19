//! `KILL SESSION`, in a test binary of its own. NebulaGraph applies a kill
//! through the meta service a moment later, and while it does, statements
//! of other sessions running at the same time can fail ("Execution had been
//! killed", "Session not existed"). Cargo runs test binaries one after
//! another, so here no other test runs beside it, and it waits until the
//! kill has settled before it ends. Skipped unless NEBULA_URL is set.

use dbio_nebula::{Conn, Error};
use std::time::{Duration, Instant};

#[test]
fn a_lost_session_closes_the_connection() {
    let Some(u) = std::env::var("NEBULA_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&u).unwrap();
    let mut admin = Conn::connect(&u).unwrap();
    let id = c.session_id();
    admin.execute(&format!("KILL SESSION {id}"), &()).unwrap();
    let e = c.execute("YIELD 1", &()).unwrap_err();
    assert!(e.is_fatal(), "{e}");
    assert!(c.is_closed());
    assert!(matches!(c.execute("YIELD 1", &()), Err(Error::Closed)));

    // Settled: the session is gone from the list, and a statement of a
    // session of its own runs.
    let start = Instant::now();
    loop {
        let gone = admin
            .execute("SHOW SESSIONS", &())
            .ok()
            .map(|rs| !rs.rows().any(|r| r.get::<i64, _>("SessionId").ok() == Some(id)));
        let mut fresh = Conn::connect(&u).unwrap();
        if gone == Some(true) && fresh.query_scalar::<i64, _>("YIELD 1", &()).ok() == Some(1) {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "the kill has not settled");
        std::thread::sleep(Duration::from_millis(200));
    }
}
