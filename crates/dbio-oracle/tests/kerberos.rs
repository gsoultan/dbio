//! Kerberos logons. Skipped unless ORACLE_KRB_URL is set to a server that
//! takes them, e.g. `oracle://localhost:1521/FREEPDB1?auth=kerberos`, with
//! a ticket in the credential cache for a principal the database knows as
//! a user `IDENTIFIED EXTERNALLY`.

use dbio_oracle::{Config, Conn};

/// The URL, in a build that can log on with Kerberos (the `gssapi`
/// feature): CI sets it for every build of the crate.
fn url() -> Option<String> {
    std::env::var("ORACLE_KRB_URL").ok().filter(|u| !u.is_empty() && cfg!(feature = "gssapi"))
}

#[test]
fn kerberos_logon() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let who: String = c.query_scalar("SELECT SYS_CONTEXT('USERENV', 'AUTHENTICATION_METHOD') FROM dual", &()).unwrap();
    assert_eq!(who, "KERBEROS");
    let user: String = c.query_scalar("SELECT USER FROM dual", &()).unwrap();
    eprintln!("logged on as {user}");
    let v: i64 = c.query_scalar("SELECT 1 + 1 FROM dual", &()).unwrap();
    assert_eq!(v, 2);
}

#[cfg(feature = "kinetio")]
#[test]
fn kerberos_logon_on_kinetio() {
    let Some(u) = url() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_oracle::kinetio::Conn::connect(&u).await.unwrap();
        let who: String =
            c.query_scalar("SELECT SYS_CONTEXT('USERENV', 'AUTHENTICATION_METHOD') FROM dual", &()).await.unwrap();
        assert_eq!(who, "KERBEROS");
    });
}

#[test]
fn urls_say_so() {
    let cfg: Config = "oracle://h/svc?auth=kerberos".parse().unwrap();
    let _ = cfg;
    assert!("oracle://h/svc?auth=ntlm".parse::<Config>().is_err());
}
