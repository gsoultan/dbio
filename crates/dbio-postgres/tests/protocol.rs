//! Protocol version negotiation (3.0 and PostgreSQL 18's 3.2). Needs
//! DATABASE_URL; with a server older than 18, asking for 3.2 falls back
//! to 3.0 and `min_protocol_version=3.2` is refused.

use dbio_postgres::{Config, Conn};

fn config() -> Option<Config> {
    std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty())?.parse().ok()
}

#[test]
fn negotiates_the_newest_both_have() {
    let Some(mut c) = config() else { return };
    let plain = Conn::connect_config(&c).unwrap();
    assert_eq!(plain.protocol_version(), (3, 0));
    let major: u32 = plain.parameter("server_version").unwrap_or("0").split('.').next().unwrap().parse().unwrap();
    c.max_protocol_version(2);
    let mut conn = Conn::connect_config(&c).unwrap();
    let want = if major >= 18 { 2 } else { 0 };
    assert_eq!(conn.protocol_version(), (3, want));
    let one: i32 = conn.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
    // A cancel works with the key of either length.
    let token = conn.cancel_token();
    let t = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        token.cancel().unwrap();
    });
    let r = conn.execute("SELECT pg_sleep(10)", &());
    t.join().unwrap();
    let e = r.unwrap_err();
    assert_eq!(e.code(), Some("57014"), "{e}");
    c.min_protocol_version(2);
    let r = Conn::connect_config(&c);
    assert_eq!(r.is_ok(), major >= 18);
}
