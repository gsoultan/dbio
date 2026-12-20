//! `mongodb+srv` URLs: the seed list from DNS SRV records, and options
//! from a TXT record, asked of the DNS servers over UDP (TCP when the
//! answer does not fit), each wait bounded.

use crate::config::Config;
use crate::error::{Error, Result};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::time::Duration;

const SRV: u16 = 33;
const TXT: u16 = 16;
/// How long one DNS server may take to answer, unless the connect timeout
/// is shorter.
const WAIT: Duration = Duration::from_secs(5);

/// Fills `cfg.hosts` from the SRV records of `cfg.srv`, and its options
/// from the TXT record.
pub(crate) fn resolve(cfg: &mut Config) -> Result<()> {
    let servers = if cfg.dns_servers.is_empty() { system_servers() } else { cfg.dns_servers.clone() };
    if servers.is_empty() {
        return Err(Error::Config("no DNS server to resolve a mongodb+srv URL with (none in /etc/resolv.conf)"));
    }
    let wait = cfg.connect_timeout.map_or(WAIT, |t| t.min(WAIT));
    let name = cfg.srv.clone();
    let srv_name = format!("_{}._tcp.{}", cfg.srv_service_name, name);
    let answer = ask(&servers, &srv_name, SRV, wait)?;
    let mut hosts = Vec::new();
    for rr in records(&answer, SRV)? {
        let (port, target) = srv_record(&answer, rr)?;
        check_target(&name, &target)?;
        if !hosts.iter().any(|(h, p)| *h == target && *p == port) {
            hosts.push((target, port));
        }
    }
    if hosts.is_empty() {
        return Err(Error::Config("the mongodb+srv host has no SRV records"));
    }
    if cfg.srv_max_hosts > 0 && hosts.len() > cfg.srv_max_hosts {
        // A random choice of hosts, so clients spread over them.
        let seed =
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        let mut x = seed as u64 | 1;
        for i in (1..hosts.len()).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            hosts.swap(i, (x % (i as u64 + 1)) as usize);
        }
        hosts.truncate(cfg.srv_max_hosts);
    }
    cfg.hosts = hosts;
    let answer = ask(&servers, &name, TXT, wait)?;
    let txts = records(&answer, TXT)?;
    if txts.len() > 1 {
        return Err(Error::Config("the mongodb+srv host has more than one TXT record"));
    }
    if let Some(rr) = txts.first() {
        let mut txt = String::new();
        let mut r = rr.data;
        while let Some((&n, rest)) = r.split_first() {
            let s = rest.get(..usize::from(n)).ok_or(Error::Protocol("a TXT record that ends early"))?;
            txt.push_str(std::str::from_utf8(s).map_err(|_| Error::Config("a TXT record that is not text"))?);
            r = rest.get(usize::from(n)..).unwrap_or_default();
        }
        cfg.apply_txt(&txt)?;
    }
    Ok(())
}

/// The name servers of `/etc/resolv.conf`.
fn system_servers() -> Vec<SocketAddr> {
    let Ok(text) = std::fs::read_to_string("/etc/resolv.conf") else { return Vec::new() };
    text.lines()
        .filter_map(|l| l.trim().strip_prefix("nameserver"))
        .filter_map(|a| a.trim().split('%').next()?.parse::<std::net::IpAddr>().ok())
        .map(|ip| SocketAddr::new(ip, 53))
        .take(3)
        .collect()
}

/// A target must lie under the SRV name's domain: the name less its first
/// label, or, for a name of fewer than three labels, the name itself, of
/// which it must then be a subdomain.
fn check_target(name: &str, target: &str) -> Result<()> {
    let labels = name.split('.').count();
    let parent = if labels >= 3 { name.split_once('.').map_or(name, |(_, p)| p) } else { name };
    let ok = target.len() > parent.len()
        && target.ends_with(parent)
        && target.as_bytes().get(target.len() - parent.len() - 1) == Some(&b'.')
        && (labels >= 3 || target != name);
    if ok { Ok(()) } else { Err(Error::Config("an SRV record names a host outside the mongodb+srv host's domain")) }
}

/// Asks each server in turn until one answers: over UDP, then TCP if the
/// answer was cut short.
fn ask(servers: &[SocketAddr], name: &str, kind: u16, wait: Duration) -> Result<Vec<u8>> {
    let mut id = [0u8; 2];
    dbio_core::random::fill_random(&mut id).map_err(Error::Io)?;
    let id = u16::from_be_bytes(id);
    let q = query(id, name, kind)?;
    let mut last = Error::Config("no DNS server answered");
    for &server in servers {
        match ask_one(server, &q, id, wait) {
            Ok(a) => return Ok(a),
            Err(e) => last = e,
        }
    }
    Err(last)
}

fn ask_one(server: SocketAddr, q: &[u8], id: u16, wait: Duration) -> Result<Vec<u8>> {
    let local: SocketAddr = if server.is_ipv4() { ([0, 0, 0, 0], 0).into() } else { ([0u16; 8], 0).into() };
    let sock = UdpSocket::bind(local)?;
    sock.set_read_timeout(Some(wait))?;
    sock.set_write_timeout(Some(wait))?;
    sock.connect(server)?;
    sock.send(q)?;
    let mut buf = vec![0u8; 4096];
    let deadline = std::time::Instant::now() + wait;
    loop {
        let n = sock.recv(&mut buf)?;
        let a = buf.get(..n).unwrap_or_default();
        // An answer to another query, or none at all, is passed over.
        if a.len() < 12 || a.get(..2) != Some(&id.to_be_bytes()[..]) || a.get(2).is_some_and(|f| f & 0x80 == 0) {
            if std::time::Instant::now() >= deadline {
                return Err(Error::Io(std::io::ErrorKind::TimedOut.into()));
            }
            continue;
        }
        if a.get(2).is_some_and(|f| f & 0x02 != 0) {
            return ask_tcp(server, q, id, wait);
        }
        buf.truncate(n);
        return check_answer(buf);
    }
}

fn ask_tcp(server: SocketAddr, q: &[u8], id: u16, wait: Duration) -> Result<Vec<u8>> {
    let mut s = TcpStream::connect_timeout(&server, wait)?;
    s.set_read_timeout(Some(wait))?;
    s.set_write_timeout(Some(wait))?;
    let mut msg = Vec::with_capacity(q.len() + 2);
    msg.extend_from_slice(&(q.len() as u16).to_be_bytes());
    msg.extend_from_slice(q);
    s.write_all(&msg)?;
    let mut len = [0u8; 2];
    s.read_exact(&mut len)?;
    let mut a = vec![0u8; usize::from(u16::from_be_bytes(len))];
    s.read_exact(&mut a)?;
    if a.len() < 12 || a.get(..2) != Some(&id.to_be_bytes()[..]) {
        return Err(Error::Protocol("a DNS answer to another query"));
    }
    check_answer(a)
}

/// An answer that is not an error, but for a name that does not exist,
/// which has no records.
fn check_answer(a: Vec<u8>) -> Result<Vec<u8>> {
    match a.get(3).map(|f| f & 0x0f) {
        Some(0) => Ok(a),
        // NXDOMAIN: no records.
        Some(3) => Ok(Vec::new()),
        _ => Err(Error::Config("the DNS server failed the query")),
    }
}

/// A query for `name`'s records of type `kind`, recursion desired.
fn query(id: u16, name: &str, kind: u16) -> Result<Vec<u8>> {
    let mut q = Vec::with_capacity(name.len() + 18);
    q.extend_from_slice(&id.to_be_bytes());
    q.extend_from_slice(&[0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0]);
    for label in name.split('.').filter(|l| !l.is_empty()) {
        if label.len() > 63 {
            return Err(Error::Config("a DNS name with a label longer than 63 bytes"));
        }
        q.push(label.len() as u8);
        q.extend_from_slice(label.as_bytes());
    }
    q.push(0);
    q.extend_from_slice(&kind.to_be_bytes());
    q.extend_from_slice(&1u16.to_be_bytes());
    Ok(q)
}

/// A resource record's data, and where it starts in the message.
#[derive(Clone, Copy)]
struct Rr<'a> {
    at: usize,
    data: &'a [u8],
}

/// The answer records of type `kind`; none for an empty answer.
fn records(m: &[u8], kind: u16) -> Result<Vec<Rr<'_>>> {
    if m.is_empty() {
        return Ok(Vec::new());
    }
    let bad = || Error::Protocol("a malformed DNS answer");
    let u16_at = |p: usize| m.get(p..p + 2).and_then(|b| b.try_into().ok()).map(u16::from_be_bytes).ok_or_else(bad);
    let qd = u16_at(4)?;
    let an = u16_at(6)?;
    let mut p = 12;
    for _ in 0..qd {
        p = skip_name(m, p)? + 4;
    }
    let mut out = Vec::new();
    for _ in 0..an {
        p = skip_name(m, p)?;
        let t = u16_at(p)?;
        let len = usize::from(u16_at(p + 8)?);
        let at = p + 10;
        let data = m.get(at..at + len).ok_or_else(bad)?;
        if t == kind {
            out.push(Rr { at, data });
        }
        p = at + len;
    }
    Ok(out)
}

/// Where the name at `p` ends.
fn skip_name(m: &[u8], mut p: usize) -> Result<usize> {
    loop {
        let &n = m.get(p).ok_or(Error::Protocol("a DNS name that ends early"))?;
        match n {
            0 => return Ok(p + 1),
            n if n & 0xc0 == 0xc0 => return Ok(p + 2),
            n => p += 1 + usize::from(n),
        }
    }
}

/// The name at `p`, following compression pointers a bounded number of
/// times, in lower case without the root's dot.
fn read_name(m: &[u8], mut p: usize) -> Result<String> {
    let bad = || Error::Protocol("a malformed DNS name");
    let mut name = String::new();
    for _ in 0..128 {
        let &n = m.get(p).ok_or_else(bad)?;
        match n {
            0 => return Ok(name),
            n if n & 0xc0 == 0xc0 => {
                let &lo = m.get(p + 1).ok_or_else(bad)?;
                p = usize::from(n & 0x3f) << 8 | usize::from(lo);
            }
            n if n & 0xc0 == 0 => {
                let label = m.get(p + 1..p + 1 + usize::from(n)).ok_or_else(bad)?;
                if !name.is_empty() {
                    name.push('.');
                }
                name.push_str(&std::str::from_utf8(label).map_err(|_| bad())?.to_ascii_lowercase());
                if name.len() > 255 {
                    return Err(bad());
                }
                p += 1 + usize::from(n);
            }
            _ => return Err(bad()),
        }
    }
    Err(bad())
}

/// An SRV record's port and target.
fn srv_record(m: &[u8], rr: Rr<'_>) -> Result<(u16, String)> {
    let port = rr.data.get(4..6).and_then(|b| b.try_into().ok()).map(u16::from_be_bytes);
    let port = port.ok_or(Error::Protocol("an SRV record that ends early"))?;
    Ok((port, read_name(m, rr.at + 6)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer to `q` holding `records`, each (type, data written by the
    /// closure, given where its data starts).
    fn answer(q: &[u8], rcode: u8, records: &[(u16, Vec<u8>)]) -> Vec<u8> {
        let mut a = q.to_vec();
        a[2] = 0x81;
        a[3] = 0x80 | rcode;
        a[6..8].copy_from_slice(&(records.len() as u16).to_be_bytes());
        for (t, data) in records {
            a.extend_from_slice(&[0xc0, 12]);
            a.extend_from_slice(&t.to_be_bytes());
            a.extend_from_slice(&[0, 1, 0, 0, 0, 60]);
            a.extend_from_slice(&(data.len() as u16).to_be_bytes());
            a.extend_from_slice(data);
        }
        a
    }

    fn srv_data(port: u16, target: &str) -> Vec<u8> {
        let mut d = vec![0, 1, 0, 5];
        d.extend_from_slice(&port.to_be_bytes());
        for l in target.split('.') {
            d.push(l.len() as u8);
            d.extend_from_slice(l.as_bytes());
        }
        d.push(0);
        d
    }

    /// A DNS server on a UDP port that answers as `reply` says, `n` times.
    fn server(reply: impl Fn(&[u8]) -> Vec<u8> + Send + 'static, n: usize) -> SocketAddr {
        let s = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = s.local_addr().unwrap();
        std::thread::spawn(move || {
            let mut buf = [0u8; 512];
            for _ in 0..n {
                let Ok((k, from)) = s.recv_from(&mut buf) else { return };
                let _ = s.send_to(&reply(&buf[..k]), from);
            }
        });
        addr
    }

    #[test]
    fn seed_list_and_options_from_dns() {
        let addr = server(
            |q| {
                let kind = u16::from_be_bytes([q[q.len() - 4], q[q.len() - 3]]);
                if kind == SRV {
                    answer(q, 0, &[(SRV, srv_data(27017, "a.example.com")), (SRV, srv_data(27018, "B.example.com"))])
                } else {
                    answer(q, 0, &[(TXT, b"\x15replicaSet=rs0&authSo\x0curce=admin42".to_vec())])
                }
            },
            2,
        );
        let mut cfg: Config = "mongodb+srv://u:p@cluster.example.com/db".parse().unwrap();
        cfg.dns_servers(&[addr]);
        resolve(&mut cfg).unwrap();
        assert_eq!(cfg.hosts, vec![("a.example.com".to_string(), 27017), ("b.example.com".to_string(), 27018)]);
        assert_eq!(cfg.replica_set, "rs0");
        assert_eq!(cfg.auth_source, "admin42");
    }

    #[test]
    fn refusals() {
        // A target outside the domain.
        let addr = server(|q| answer(q, 0, &[(SRV, srv_data(1, "evil.com"))]), 1);
        let mut cfg: Config = "mongodb+srv://cluster.example.com".parse().unwrap();
        cfg.dns_servers(&[addr]);
        assert!(resolve(&mut cfg).is_err());
        // No such name.
        let addr = server(|q| answer(q, 3, &[]), 1);
        cfg.dns_servers(&[addr]);
        assert!(resolve(&mut cfg).is_err());
        // A server that never answers: bounded by the connect timeout.
        let silent = UdpSocket::bind("127.0.0.1:0").unwrap();
        cfg.dns_servers(&[silent.local_addr().unwrap()]);
        cfg.connect_timeout(Duration::from_millis(200));
        let t = std::time::Instant::now();
        assert!(resolve(&mut cfg).is_err());
        assert!(t.elapsed() < Duration::from_secs(2));
        // srvMaxHosts picks that many.
        let addr = server(
            |q| {
                let kind = u16::from_be_bytes([q[q.len() - 4], q[q.len() - 3]]);
                if kind == SRV {
                    let rs: Vec<(u16, Vec<u8>)> =
                        (0..5).map(|i| (SRV, srv_data(1000 + i, &format!("h{i}.example.com")))).collect();
                    answer(q, 0, &rs)
                } else {
                    answer(q, 0, &[])
                }
            },
            2,
        );
        let mut cfg: Config = "mongodb+srv://cluster.example.com/?srvMaxHosts=2".parse().unwrap();
        cfg.dns_servers(&[addr]);
        resolve(&mut cfg).unwrap();
        assert_eq!(cfg.hosts.len(), 2);
    }

    #[test]
    fn targets_and_names() {
        assert!(check_target("cluster.example.com", "a.example.com").is_ok());
        assert!(check_target("cluster.example.com", "a.b.example.com").is_ok());
        assert!(check_target("cluster.example.com", "aexample.com").is_err());
        assert!(check_target("cluster.example.com", "example.com").is_err());
        assert!(check_target("example.com", "a.example.com").is_ok());
        assert!(check_target("example.com", "example.com").is_err());
        assert!(check_target("localhost", "a.localhost").is_ok());
        // Names that loop, or run off the message, fail.
        let m = [0u8, 0, 0, 0, 0xc0, 4];
        assert!(read_name(&m, 4).is_err());
        assert!(read_name(&[5, b'a'], 0).is_err());
        assert!(records(&[0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0], SRV).is_err());
        for i in 0..64u8 {
            let junk: Vec<u8> = (0..40u8).map(|k| k.wrapping_mul(i).wrapping_add(7)).collect();
            let _ = records(&junk, SRV);
            let _ = read_name(&junk, 12);
        }
    }
}
