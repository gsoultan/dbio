//! Integrated security (Kerberos) in LOGIN7. Needs the `gssapi` feature,
//! a ticket for the client principal (`kinit`) and MSSQL_KRB_URL with
//! `integrated security=true`. A server joined to Active Directory with
//! a login for the principal accepts it; a server with only a keytab
//! (no directory to map the principal to a login) runs the SSPI exchange
//! and then refuses the login with 18452 or 18456, which still shows the
//! token went where the server reads it.
#![cfg(feature = "gssapi")]

use dbio_mssql::{Conn, Error};

fn url() -> Option<String> {
    std::env::var("MSSQL_KRB_URL").ok().filter(|u| !u.is_empty())
}

#[test]
fn integrated_login() {
    let Some(url) = url() else { return };
    match Conn::connect(&url) {
        Ok(mut c) => {
            let who: String = c.query_scalar("SELECT SYSTEM_USER", &()).unwrap();
            assert!(!who.is_empty());
        }
        Err(Error::Db(e)) => assert!(matches!(e.number, 18452 | 18456), "{e:?}"),
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn a_wrong_spn_is_a_kerberos_error() {
    let Some(url) = url() else { return };
    match Conn::connect(&format!("{url}&ServerSPN=MSSQLSvc/nowhere:1")) {
        Err(Error::Kerberos(_)) => {}
        r => panic!("expected a Kerberos error, got {:?}", r.err()),
    }
}
