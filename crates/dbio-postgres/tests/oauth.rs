//! OAuth logins (SASL OAUTHBEARER, PostgreSQL 18) against a scripted fake
//! server: the token goes out as RFC 7628 says, a refusal ends with the
//! server's error, and a server that wants a token gets a clear error when
//! there is none. Needs no database.

use dbio_postgres::{Config, Conn, Error, SslMode};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn read_startup(s: &mut TcpStream) {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).unwrap();
    let mut rest = vec![0u8; i32::from_be_bytes(len) as usize - 4];
    s.read_exact(&mut rest).unwrap();
}

fn read_msg(s: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 5];
    s.read_exact(&mut head).unwrap();
    let len = i32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4;
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).unwrap();
    (head[0], body)
}

fn sasl(mechs: &[&str]) -> Vec<u8> {
    let mut b = 10i32.to_be_bytes().to_vec();
    for m in mechs {
        b.extend_from_slice(m.as_bytes());
        b.push(0);
    }
    b.push(0);
    msg(b'R', &b)
}

fn ready() -> Vec<u8> {
    let mut v = msg(b'R', &0i32.to_be_bytes());
    v.extend(msg(b'S', b"server_version\x0018.0\x00"));
    v.extend(msg(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
    v.extend(msg(b'Z', b"I"));
    v
}

/// Serves one login with `script`, returning what the client sent.
fn fake(script: impl FnOnce(&mut TcpStream) + Send + 'static) -> (Config, std::thread::JoinHandle<()>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let h = std::thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        read_startup(&mut s);
        script(&mut s);
    });
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).user("u").dbname("d").ssl_mode(SslMode::Disable);
    cfg.connect_timeout(Duration::from_secs(5));
    (cfg, h)
}

#[test]
fn a_token_is_sent_as_rfc_7628_says() {
    let (mut cfg, h) = fake(|s| {
        s.write_all(&sasl(&["OAUTHBEARER"])).unwrap();
        let (tag, body) = read_msg(s);
        assert_eq!(tag, b'p');
        let mut want = b"OAUTHBEARER\0".to_vec();
        let first = b"n,,\x01auth=Bearer abc.DEF-123\x01\x01";
        want.extend_from_slice(&(first.len() as i32).to_be_bytes());
        want.extend_from_slice(first);
        assert_eq!(body, want);
        s.write_all(&ready()).unwrap();
        let _ = read_msg(s); // Terminate
    });
    cfg.oauth_token("abc.DEF-123");
    let c = Conn::connect_config(&cfg).unwrap();
    drop(c);
    h.join().unwrap();
}

#[test]
fn a_refused_token_ends_with_the_servers_error() {
    let (mut cfg, h) = fake(|s| {
        s.write_all(&sasl(&["OAUTHBEARER"])).unwrap();
        let _ = read_msg(s);
        let mut cont = 11i32.to_be_bytes().to_vec();
        cont.extend_from_slice(br#"{"status":"invalid_token"}"#);
        s.write_all(&msg(b'R', &cont)).unwrap();
        let (tag, body) = read_msg(s);
        assert_eq!((tag, body.as_slice()), (b'p', &b"\x01"[..]));
        s.write_all(&msg(b'E', b"SFATAL\0C28000\0MOAuth bearer authentication failed\0\0")).unwrap();
    });
    cfg.oauth_token("expired");
    match Conn::connect_config(&cfg) {
        Err(Error::Db(e)) => assert_eq!(e.code, "28000"),
        other => panic!("{other:?}"),
    }
    h.join().unwrap();
}

#[test]
fn no_token_for_a_server_that_wants_one() {
    let (cfg, h) = fake(|s| {
        s.write_all(&sasl(&["OAUTHBEARER"])).unwrap();
        let mut b = [0u8; 1];
        let _ = s.read(&mut b);
    });
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(e.to_string().contains("oauth_token"), "{e}");
    h.join().unwrap();
}

#[test]
fn scram_is_used_when_the_server_offers_no_oauth() {
    let (mut cfg, h) = fake(|s| {
        s.write_all(&sasl(&["SCRAM-SHA-256"])).unwrap();
        let (tag, body) = read_msg(s);
        assert_eq!(tag, b'p');
        assert!(body.starts_with(b"SCRAM-SHA-256\0"));
    });
    cfg.oauth_token("t").password("p");
    assert!(Conn::connect_config(&cfg).is_err());
    h.join().unwrap();
}

#[test]
fn a_token_with_separators_is_refused() {
    let (mut cfg, h) = fake(|s| {
        s.write_all(&sasl(&["OAUTHBEARER"])).unwrap();
        let mut b = [0u8; 1];
        let _ = s.read(&mut b);
    });
    cfg.oauth_token("a\x01auth=Bearer b");
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(e.to_string().contains("bearer token"), "{e}");
    h.join().unwrap();
}
