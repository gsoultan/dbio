//! The SQL Server Browser service (MC-SQLR): asked over UDP 1434 for the
//! TCP port of a named instance.

use crate::error::{Error, Result};
use std::net::UdpSocket;
use std::time::Duration;

/// Asks `host`'s browser service for `instance`'s TCP port, waiting at most
/// `timeout` (one second when none is set).
pub(crate) fn instance_port(host: &str, instance: &str, timeout: Option<Duration>) -> Result<u16> {
    let timeout = timeout.unwrap_or(Duration::from_secs(1)).max(Duration::from_millis(10));
    let sock = UdpSocket::bind(("::", 0)).or_else(|_| UdpSocket::bind(("0.0.0.0", 0))).map_err(Error::Io)?;
    sock.set_read_timeout(Some(timeout)).map_err(Error::Io)?;
    sock.connect((host, 1434)).map_err(Error::Io)?;
    // CLNT_UCAST_INST: 0x04 and the instance's name.
    let mut req = Vec::with_capacity(instance.len() + 2);
    req.push(4);
    req.extend_from_slice(instance.as_bytes());
    req.push(0);
    sock.send(&req).map_err(Error::Io)?;
    let mut buf = [0u8; 4096];
    let n = sock.recv(&mut buf).map_err(|e| match e.kind() {
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
            Error::Config("the SQL Server Browser service did not answer for the named instance")
        }
        _ => Error::Io(e),
    })?;
    parse(buf.get(..n).unwrap_or_default(), instance)
}

/// The `tcp` port of `instance` in an SVR_RESP: 0x05, a 16-bit length, and
/// `key;value;` pairs, instances separated by an empty pair.
pub(crate) fn parse(resp: &[u8], instance: &str) -> Result<u16> {
    let bad = Error::Protocol("a malformed answer from the SQL Server Browser service");
    let (&[kind, l0, l1], rest) = resp.split_first_chunk::<3>().ok_or(bad)?;
    if kind != 5 {
        return Err(Error::Protocol("a malformed answer from the SQL Server Browser service"));
    }
    let len = usize::from(u16::from_le_bytes([l0, l1]));
    let text = rest.get(..len.min(rest.len())).ok_or(Error::Protocol("a short answer from the browser service"))?;
    let text = String::from_utf8_lossy(text);
    for server in text.split(";;") {
        let mut fields = server.split(';');
        let (mut name, mut tcp) = (None, None);
        while let (Some(k), Some(v)) = (fields.next(), fields.next()) {
            if k.eq_ignore_ascii_case("InstanceName") {
                name = Some(v);
            } else if k.eq_ignore_ascii_case("tcp") {
                tcp = Some(v);
            }
        }
        if name.is_some_and(|n| n.eq_ignore_ascii_case(instance)) {
            return tcp.and_then(|p| p.parse().ok()).ok_or(Error::Config("the named instance does not listen on TCP"));
        }
    }
    Err(Error::Config("the SQL Server Browser service does not know the named instance"))
}

#[cfg(test)]
mod tests {
    use super::parse;

    fn resp(s: &str) -> Vec<u8> {
        let mut v = vec![5];
        v.extend_from_slice(&(s.len() as u16).to_le_bytes());
        v.extend_from_slice(s.as_bytes());
        v
    }

    #[test]
    fn answers() {
        let one = "ServerName;BOX;InstanceName;SQLEXPRESS;IsClustered;No;Version;16.0.1000.6;tcp;49731;;";
        assert_eq!(parse(&resp(one), "sqlexpress").unwrap(), 49731);
        let two = "ServerName;BOX;InstanceName;A;IsClustered;No;Version;15.0;tcp;1500;;\
                   ServerName;BOX;InstanceName;B;IsClustered;No;Version;16.0;np;\\\\BOX\\pipe\\sql\\query;tcp;1600;;";
        assert_eq!(parse(&resp(two), "B").unwrap(), 1600);
        assert!(parse(&resp(two), "C").is_err());
        let no_tcp = "ServerName;BOX;InstanceName;P;IsClustered;No;Version;16.0;np;\\\\BOX\\pipe;;";
        assert!(parse(&resp(no_tcp), "P").is_err());
        for bad in [&[][..], &[5, 1][..], &[4, 0, 0][..]] {
            assert!(parse(bad, "A").is_err());
        }
        let r = resp(one);
        for i in 0..r.len() {
            let _ = parse(&r[..i], "SQLEXPRESS");
        }
    }
}
