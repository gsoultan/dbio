//! Native network encryption and checksums. Skipped unless ORACLE_URL is
//! set and ORACLE_NATIVE says the server requests both (`SQLNET.ENCRYPTION_SERVER`
//! and `SQLNET.CRYPTO_CHECKSUM_SERVER` = `REQUESTED`).

use dbio_oracle::{Config, Conn, NativeSecurity};

fn config() -> Option<Config> {
    std::env::var("ORACLE_NATIVE").ok().filter(|v| !v.is_empty())?;
    let u = std::env::var("ORACLE_URL").ok().filter(|u| !u.is_empty())?;
    Some(u.parse().unwrap())
}

/// The session's network services, as the server lists them.
fn services(c: &mut Conn) -> String {
    c.query_scalar(
        "SELECT LISTAGG(network_service_banner, '|') FROM v$session_connect_info WHERE sid = SYS_CONTEXT('USERENV', 'SID')",
        &(),
    )
    .unwrap()
}

#[test]
fn a_requesting_server_turns_both_on() {
    let Some(cfg) = config() else { return };
    let mut c = Conn::connect_config(&cfg).unwrap();
    let s = services(&mut c);
    assert!(s.contains("AES256 Encryption"), "{s}");
    assert!(s.contains("SHA256 Crypto-checksumming"), "{s}");
}

#[test]
fn rejected_keeps_them_off() {
    let Some(mut cfg) = config() else { return };
    cfg.native_encryption(NativeSecurity::Rejected).native_checksum(NativeSecurity::Rejected);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let s = services(&mut c);
    assert!(!s.contains("Encryption service adapter"), "{s}");
    assert!(!s.contains("checksumming service adapter"), "{s}");
}

#[test]
fn each_on_its_own() {
    let Some(mut cfg) = config() else { return };
    cfg.native_encryption(NativeSecurity::Required).native_checksum(NativeSecurity::Rejected);
    let s = services(&mut Conn::connect_config(&cfg).unwrap());
    assert!(s.contains("AES256 Encryption") && !s.contains("checksumming service adapter"), "{s}");
    cfg.native_encryption(NativeSecurity::Rejected).native_checksum(NativeSecurity::Required);
    let s = services(&mut Conn::connect_config(&cfg).unwrap());
    assert!(!s.contains("Encryption service adapter") && s.contains("SHA256 Crypto-checksumming"), "{s}");
}

#[test]
fn large_requests_and_replies_and_errors_go_through() {
    let Some(mut cfg) = config() else { return };
    cfg.native_encryption(NativeSecurity::Required).native_checksum(NativeSecurity::Required);
    let mut c = Conn::connect_config(&cfg).unwrap();
    // A bind and a result over many packets.
    let big: String = (0..30_000).map(|i| char::from(b'a' + (i % 26) as u8)).collect();
    let back: String = c.query_scalar("SELECT TO_CLOB(:1) || TO_CLOB(:1) FROM dual", &(big.as_str(),)).unwrap();
    assert_eq!(back.len(), 60_000);
    assert!(back.starts_with(&big[..100]));
    let n: i64 =
        c.query_scalar("SELECT COUNT(*) FROM (SELECT LEVEL FROM dual CONNECT BY LEVEL <= 50000)", &()).unwrap();
    assert_eq!(n, 50_000);
    let mut rows = 0;
    c.for_each("SELECT LEVEL, RPAD('x', 200, 'y') FROM dual CONNECT BY LEVEL <= 5000", &(), |r| {
        let (_, s): (i64, String) = (r.get(0)?, r.get(1)?);
        assert_eq!(s.len(), 200);
        rows += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, 5000);
    // Errors, some with a break in the middle of a fetch: the checksum's
    // key streams start anew with the reset, on both sides.
    for _ in 0..5 {
        assert!(c.execute("SELECT 1/0 FROM dual", &()).is_err());
        let e = c.query_all::<(i64,), _>("SELECT 1/(LEVEL - 3000) FROM dual CONNECT BY LEVEL <= 4000", &());
        assert!(e.is_err());
        let v: i64 = c.query_scalar("SELECT 7 FROM dual", &()).unwrap();
        assert_eq!(v, 7);
    }
}
