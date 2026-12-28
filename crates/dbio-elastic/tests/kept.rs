//! What a request does when the server hangs up: no server needed.

use dbio_elastic::{Config, Conn, Error, Refresh};
use std::time::Duration;

#[path = "../../dbio-core/tests/kept/mod.rs"]
mod kept;

fn server(f: kept::Fail) -> kept::Server {
    kept::Server::http(f, |line| {
        if line.contains("_search") {
            r#"{"took":1,"timed_out":false,"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}"#.into()
        } else {
            r#"{"_index":"i","_id":"1","_version":1,"result":"created","_seq_no":0,"_primary_term":1}"#.into()
        }
    })
}

fn open(port: u16) -> Conn {
    let mut c: Config = format!("http://127.0.0.1:{port}").parse().unwrap();
    c.read_timeout(Duration::from_millis(300));
    Conn::connect_config(&c).unwrap()
}

fn search(c: &mut Conn) -> Result<(), Error> {
    c.search("i", "{}").map(drop)
}

/// Neither a POST nor a PUT or a DELETE: a document made twice "exists
/// already", and one deleted twice "is not found".
#[test]
fn a_write_is_never_sent_twice() {
    let reads = || ("_search", search);
    kept::never_twice(server, open, reads(), ("/_doc", |c: &mut Conn| c.index("i", "", "{}", Refresh::No).map(drop)));
    kept::never_twice(
        server,
        open,
        reads(),
        ("PUT /i/_doc", |c: &mut Conn| c.index("i", "1", "{}", Refresh::No).map(drop)),
    );
    kept::never_twice(
        server,
        open,
        reads(),
        ("/_create", |c: &mut Conn| c.create("i", "1", "{}", Refresh::No).map(drop)),
    );
    kept::never_twice(server, open, reads(), ("DELETE", |c: &mut Conn| c.delete("i", "1", Refresh::No).map(drop)));
}
