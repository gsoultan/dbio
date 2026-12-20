//! Kerberos (GSSAPI) logins against a server whose pg_hba.conf asks for
//! `gss`. Skipped unless PG_KRB_URL is set (for example
//! `postgres://dbio@localhost/dbio_krb?sslmode=disable`) and a ticket is
//! in the credential cache (`kinit`).
#![cfg(feature = "gssapi")]

use dbio_postgres::{Config, Conn, Error};

fn url() -> Option<String> {
    std::env::var("PG_KRB_URL").ok().filter(|u| !u.is_empty())
}

#[test]
fn gssapi_login() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let (user, gss): (String, bool) = c
        .query_one("SELECT current_user::text, gss_authenticated FROM pg_stat_gssapi WHERE pid = pg_backend_pid()", &())
        .unwrap();
    assert!(gss);
    assert!(!user.is_empty());
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1 + 1", &()).unwrap(), 2);
}

#[test]
fn a_wrong_service_name_is_a_kerberos_error() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.krb_srv_name("nosuchservice");
    match Conn::connect_config(&cfg) {
        Err(Error::Kerberos(m)) => assert!(!m.is_empty()),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("logged in as a service that does not exist"),
    }
}

#[test]
fn gssencmode_require_is_refused() {
    let Some(u) = url() else { return };
    let sep = if u.contains('?') { '&' } else { '?' };
    assert!(format!("{u}{sep}gssencmode=require").parse::<Config>().is_err());
    let c: Config = format!("{u}{sep}gssencmode=disable&gsslib=gssapi&krbsrvname=postgres").parse().unwrap();
    Conn::connect_config(&c).unwrap();
}

#[cfg(feature = "kinetio")]
#[test]
fn gssapi_login_on_kinetio() {
    let Some(u) = url() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_postgres::kinetio::Conn::connect(&u).await.unwrap();
        let gss: bool = c
            .query_scalar("SELECT gss_authenticated FROM pg_stat_gssapi WHERE pid = pg_backend_pid()", &())
            .await
            .unwrap();
        assert!(gss);
    });
}
