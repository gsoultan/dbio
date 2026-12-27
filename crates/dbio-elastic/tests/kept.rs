//! What a request does when the server hangs up: no server needed.

use dbio_elastic::{Config, Conn, Refresh};
use std::time::Duration;

#[path = "../../dbio-core/tests/kept/mod.rs"]
mod kept;

#[test]
fn a_post_that_writes_is_never_sent_twice() {
    kept::never_twice(
        |f| {
            kept::Server::http(f, |line| {
                if line.contains("_search") {
                    r#"{"took":1,"timed_out":false,"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}"#.into()
                } else {
                    r#"{"_index":"i","_id":"1","_version":1,"result":"created","_seq_no":0,"_primary_term":1}"#.into()
                }
            })
        },
        |port| {
            let mut c: Config = format!("http://127.0.0.1:{port}").parse().unwrap();
            c.read_timeout(Duration::from_millis(300));
            Conn::connect_config(&c).unwrap()
        },
        ("_search", |c: &mut Conn| c.search("i", "{}").map(drop)),
        ("/_doc", |c| c.index("i", "", "{}", Refresh::No).map(drop)),
    );
}
