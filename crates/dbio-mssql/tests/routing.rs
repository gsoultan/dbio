//! Azure SQL's gateway redirect: a fake gateway answers the login with a
//! routing ENVCHANGE that names the real server (from MSSQL_URL), and the
//! connection must end up there, logged in. Without MSSQL_URL, only the
//! malformed-route case runs.

use dbio_mssql::{Config, Conn, Encrypt};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::Duration;

fn packets(body: &[u8]) -> Vec<u8> {
    let n = body.len() + 8;
    let mut out = vec![4, 1, (n >> 8) as u8, n as u8, 0, 0, 1, 0];
    out.extend_from_slice(body);
    out
}

fn utf16(out: &mut Vec<u8>, s: &str) {
    for u in s.encode_utf16() {
        out.extend_from_slice(&u.to_le_bytes());
    }
}

/// The gateway's login reply: LOGINACK, the route, DONE.
fn routed_login(host: &str, port: u16, garbage: bool) -> Vec<u8> {
    let mut b = Vec::new();
    let mut ack = vec![1, 0x74, 0, 0, 4, 7];
    utf16(&mut ack, "Gateway");
    ack.extend_from_slice(&[16, 0, 0x10, 0x27]);
    b.push(0xad);
    b.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    b.extend_from_slice(&ack);
    let mut value = vec![if garbage { 1 } else { 0 }];
    value.extend_from_slice(&port.to_le_bytes());
    value.extend_from_slice(&(host.encode_utf16().count() as u16).to_le_bytes());
    utf16(&mut value, host);
    let mut env = vec![20];
    env.extend_from_slice(&(value.len() as u16).to_le_bytes());
    env.extend_from_slice(&value);
    env.extend_from_slice(&[0, 0]);
    b.push(0xe3);
    b.extend_from_slice(&(env.len() as u16).to_le_bytes());
    b.extend_from_slice(&env);
    b.extend_from_slice(&[0xfd, 0, 0, 0xc1, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    packets(&b)
}

/// Serves one gateway login, routing to `host:port`.
fn gateway(host: String, port: u16, garbage: bool) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let me = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut buf = vec![0u8; 1 << 16];
        let _ = s.read(&mut buf);
        let mut pre = vec![0, 0, 11, 0, 6, 1, 0, 17, 0, 1, 0xff];
        pre.extend_from_slice(&[16, 0, 0x10, 0x27, 0, 0, 2]);
        let _ = s.write_all(&packets(&pre));
        let _ = s.read(&mut buf);
        let _ = s.write_all(&routed_login(&host, port, garbage));
        let _ = s.read(&mut buf);
    });
    me
}

#[test]
fn follows_the_gateway_to_the_server() {
    let Some(url) = std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty()) else { return };
    let real: Config = url.parse().unwrap();
    let mut cfg = real.clone();
    cfg.encrypt(Encrypt::Off);
    // The real server must take an unencrypted login for this test.
    if Conn::connect_config(&cfg).is_err() {
        return;
    }
    let (host, port) = real.address();
    let g = gateway(host.to_string(), port, false);
    cfg.host("127.0.0.1", g);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let one: i32 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
}

#[test]
fn a_route_it_cannot_follow_is_an_error() {
    let g = gateway("x".into(), 1, true);
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", g).user("u").password("p").encrypt(Encrypt::Off);
    cfg.connect_timeout(Duration::from_secs(5));
    assert!(Conn::connect_config(&cfg).is_err());
}
