//! `inet`, `cidr`, `macaddr` and `macaddr8`.

use super::{Format, FromSql, IsNull, Oid, ToSql, bad, fixed, oid, wrong};
use crate::error::Result;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

const AF_INET: u8 = 2;
const AF_INET6: u8 = 3;

/// An `inet` or `cidr` value: an address and its netmask length.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Inet {
    /// The address.
    pub addr: IpAddr,
    /// The netmask length: up to 32 for IPv4, 128 for IPv6.
    pub prefix: u8,
}

impl Inet {
    /// An address with the given netmask length; `None` if it is too long.
    pub fn new(addr: IpAddr, prefix: u8) -> Option<Self> {
        (prefix <= max_prefix(addr)).then_some(Inet { addr, prefix })
    }
}

fn max_prefix(addr: IpAddr) -> u8 {
    if addr.is_ipv4() { 32 } else { 128 }
}

impl std::fmt::Display for Inet {
    /// As PostgreSQL writes an `inet`: the netmask left out when it covers
    /// the whole address.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.addr)?;
        if self.prefix != max_prefix(self.addr) { write!(f, "/{}", self.prefix) } else { Ok(()) }
    }
}

fn is_net(ty: Oid) -> bool {
    ty == oid::INET || ty == oid::CIDR
}

pub(super) fn decode_inet(ty: Oid, raw: &[u8]) -> Result<(Inet, bool)> {
    let malformed = || bad::<Inet>(ty, "malformed inet");
    let (head, addr) = raw.split_at_checked(4).ok_or_else(malformed)?;
    let [family, prefix, is_cidr, n] = fixed::<4, Inet>(ty, head)?;
    let addr = match (family, n) {
        (AF_INET, 4) => IpAddr::V4(Ipv4Addr::from(fixed::<4, Inet>(ty, addr)?)),
        (AF_INET6, 16) => IpAddr::V6(Ipv6Addr::from(fixed::<16, Inet>(ty, addr)?)),
        _ => return Err(malformed()),
    };
    Ok((Inet::new(addr, prefix).ok_or_else(malformed)?, is_cidr != 0))
}

fn encode_inet(v: Inet, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
    if !is_net(ty) {
        return Err(wrong::<Inet>(ty));
    }
    if ty == oid::CIDR {
        // cidr refuses bits set past the netmask.
        let ok = match v.addr {
            IpAddr::V4(a) => u32::from(a) & u32::MAX.checked_shr(u32::from(v.prefix)).unwrap_or(0) == 0,
            IpAddr::V6(a) => u128::from(a) & u128::MAX.checked_shr(u32::from(v.prefix)).unwrap_or(0) == 0,
        };
        if !ok {
            return Err(bad::<Inet>(ty, "a cidr with bits set past its netmask"));
        }
    }
    match v.addr {
        IpAddr::V4(a) => {
            out.extend_from_slice(&[AF_INET, v.prefix, u8::from(ty == oid::CIDR), 4]);
            out.extend_from_slice(&a.octets());
        }
        IpAddr::V6(a) => {
            out.extend_from_slice(&[AF_INET6, v.prefix, u8::from(ty == oid::CIDR), 16]);
            out.extend_from_slice(&a.octets());
        }
    }
    Ok(IsNull::No(Format::Binary))
}

impl ToSql for Inet {
    fn type_oid(&self) -> Oid {
        oid::INET
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        encode_inet(*self, ty, out)
    }
}

impl FromSql<'_> for Inet {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match format {
            Format::Binary if is_net(ty) => decode_inet(ty, raw).map(|(v, _)| v),
            _ => Err(wrong::<Inet>(ty)),
        }
    }
}

impl ToSql for IpAddr {
    fn type_oid(&self) -> Oid {
        oid::INET
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        encode_inet(Inet { addr: *self, prefix: max_prefix(*self) }, ty, out)
    }
}

impl FromSql<'_> for IpAddr {
    /// The address alone; a value with a netmask shorter than the address
    /// is a network, read as an [`Inet`].
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        let v = Inet::from_sql(ty, format, raw)?;
        if v.prefix != max_prefix(v.addr) {
            return Err(bad::<IpAddr>(ty, "a network, not one address: read it as an Inet"));
        }
        Ok(v.addr)
    }
}

/// A `macaddr` (6 bytes) or `macaddr8` (8 bytes) value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MacAddr(pub [u8; 6]);

/// A `macaddr8` value, EUI-64.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MacAddr8(pub [u8; 8]);

impl std::fmt::Display for MacAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        hex_colons(f, &self.0)
    }
}

impl std::fmt::Display for MacAddr8 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        hex_colons(f, &self.0)
    }
}

fn hex_colons(f: &mut std::fmt::Formatter<'_>, b: &[u8]) -> std::fmt::Result {
    for (i, x) in b.iter().enumerate() {
        if i > 0 {
            f.write_str(":")?;
        }
        write!(f, "{x:02x}")?;
    }
    Ok(())
}

impl ToSql for MacAddr {
    fn type_oid(&self) -> Oid {
        oid::MACADDR
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        match ty {
            oid::MACADDR => out.extend_from_slice(&self.0),
            // As PostgreSQL converts one: FF:FE in the middle.
            oid::MACADDR8 => {
                let [a, b, c, d, e, g] = self.0;
                out.extend_from_slice(&[a, b, c, 0xff, 0xfe, d, e, g]);
            }
            t => return Err(wrong::<MacAddr>(t)),
        }
        Ok(IsNull::No(Format::Binary))
    }
}

impl FromSql<'_> for MacAddr {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::MACADDR) => fixed::<6, MacAddr>(ty, raw).map(MacAddr),
            _ => Err(wrong::<MacAddr>(ty)),
        }
    }
}

impl ToSql for MacAddr8 {
    fn type_oid(&self) -> Oid {
        oid::MACADDR8
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty != oid::MACADDR8 {
            return Err(wrong::<MacAddr8>(ty));
        }
        out.extend_from_slice(&self.0);
        Ok(IsNull::No(Format::Binary))
    }
}

impl FromSql<'_> for MacAddr8 {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::MACADDR8) => fixed::<8, MacAddr8>(ty, raw).map(MacAddr8),
            _ => Err(wrong::<MacAddr8>(ty)),
        }
    }
}
