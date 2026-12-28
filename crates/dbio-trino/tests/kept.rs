//! What a request does when the server hangs up: no server needed.

use dbio_trino::{Config, Conn};
use std::time::Duration;

#[path = "../../dbio-core/tests/kept/mod.rs"]
mod kept;

#[test]
fn a_statement_is_never_sent_twice() {
    kept::never_twice(
        |f| {
            kept::Server::http(f, |line| {
                if line.contains("/v1/info") {
                    r#"{"nodeVersion":{"version":"484"},"starting":false}"#.into()
                } else {
                    r#"{"id":"q","updateType":"INSERT","updateCount":1,"stats":{"state":"FINISHED"}}"#.into()
                }
            })
        },
        |port| {
            let mut c = Config::new();
            c.host("127.0.0.1", port).user("u", "").poll_timeout(Duration::from_millis(300));
            Conn::connect_config(&c).unwrap()
        },
        ("/v1/info", |c: &mut Conn| c.ping()),
        ("/v1/statement", |c| c.execute("INSERT INTO t SELECT 1", &()).map(drop)),
    );
}
