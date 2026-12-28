//! What a call does when the server hangs up: no server needed.

use dbio_milvus::{Config, Conn};
use std::time::Duration;

#[path = "../../dbio-core/tests/kept/mod.rs"]
mod kept;

const READ: &str = "/milvus.proto.milvus.MilvusService/GetVersion";
const WRITE: &str = "/milvus.proto.milvus.MilvusService/Insert";

fn open(port: u16) -> Conn {
    let mut c = Config::new();
    c.host("127.0.0.1", port).read_timeout(Duration::from_millis(300));
    Conn::connect_config(&c).unwrap()
}

#[test]
fn a_write_is_never_sent_twice() {
    kept::never_twice(
        kept::Server::grpc,
        open,
        (READ, |c: &mut Conn| c.invoke(READ, b"").map(drop)),
        (WRITE, |c| c.invoke(WRITE, b"").map(drop)),
    );
}

#[test]
fn nor_are_writes_in_flight_together() {
    let many = |c: &mut Conn, m| {
        let mut bad = 0;
        let r = c.invoke_many(&[(m, b""), (m, b"")], |_, r| bad += u32::from(r.is_err()));
        r.map(|_| assert_eq!(bad, 0))
    };
    let s = kept::Server::grpc(kept::Fail::Unanswered(WRITE));
    let mut c = open(s.port);
    many(&mut c, READ).unwrap();
    assert!(many(&mut c, WRITE).is_err());
    assert_eq!(s.count(WRITE), 1, "the first of the two; the second was not read");
}
