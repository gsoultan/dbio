//! Resource groups: the query nodes a collection's replicas load on.

use crate::error::{Error, Result};
use crate::proto::{self, Fields};

/// How a resource group keeps its query nodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceGroupConfig<'a> {
    /// The nodes it asks for: short of them, it takes nodes from others.
    pub requests: u32,
    /// The most nodes it keeps: past them, it gives nodes back.
    pub limits: u32,
    /// The groups to take missing nodes from first, in order.
    pub transfer_from: &'a [&'a str],
    /// The groups to give spare nodes to first, in order.
    pub transfer_to: &'a [&'a str],
}

impl ResourceGroupConfig<'_> {
    /// Writes the `ResourceGroupConfig` message as field `field`.
    pub(crate) fn write(&self, b: &mut Vec<u8>, field: u32) -> Result<()> {
        proto::message(b, field, |b| {
            // Milvus wants both, zero included.
            for (f, n) in [(1, self.requests), (2, self.limits)] {
                proto::message(b, f, |b| {
                    if n > 0 {
                        proto::uint(b, 1, u64::from(n));
                    }
                    Ok(())
                })?;
            }
            for (f, groups) in [(3, self.transfer_from), (4, self.transfer_to)] {
                for g in groups {
                    proto::message(b, f, |b| {
                        proto::bytes(b, 1, g.as_bytes());
                        Ok(())
                    })?;
                }
            }
            Ok(())
        })
    }
}

/// A resource group as the server describes it, read where it lies.
#[derive(Clone, Copy, Debug, Default)]
pub struct ResourceGroup<'a> {
    /// Its name.
    pub name: &'a str,
    /// The nodes it should have.
    pub capacity: i32,
    /// The nodes it has that are up.
    pub available_nodes: i32,
    /// The nodes it asks for and the most it keeps, as configured.
    pub requests: i32,
    /// See `requests`.
    pub limits: i32,
    loaded: &'a [u8],
}

impl<'a> ResourceGroup<'a> {
    /// Reads a `DescribeResourceGroupResponse`.
    pub(crate) fn read(resp: &'a [u8]) -> Result<Self> {
        let Some(v) = Fields::new(resp).find(2)? else {
            return Err(Error::Protocol("a resource group reply with no group"));
        };
        let body = v.bytes()?;
        let mut g = ResourceGroup { loaded: body, ..Default::default() };
        let mut f = Fields::new(body);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => g.name = v.str()?,
                2 => g.capacity = v.i64()? as i32,
                3 => g.available_nodes = v.i64()? as i32,
                7 => {
                    let mut c = Fields::new(v.bytes()?);
                    while let Some((n, v)) = c.next()? {
                        if n != 1 && n != 2 {
                            continue;
                        }
                        let node_num = match Fields::new(v.bytes()?).find(1)? {
                            Some(x) => x.i64()? as i32,
                            None => 0,
                        };
                        if n == 1 {
                            g.requests = node_num;
                        } else {
                            g.limits = node_num;
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(g)
    }

    /// The collections with replicas loaded in the group, and how many
    /// each.
    pub fn loaded_replicas(&self) -> LoadedReplicas<'a> {
        LoadedReplicas { fields: Fields::new(self.loaded) }
    }
}

/// The `(collection, replicas)` pairs of a [`ResourceGroup`].
#[derive(Debug)]
pub struct LoadedReplicas<'a> {
    fields: Fields<'a>,
}

impl<'a> LoadedReplicas<'a> {
    /// The next pair.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(&'a str, i32)>> {
        while let Some((n, v)) = self.fields.next()? {
            if n != 4 {
                continue;
            }
            let (mut name, mut count) = ("", 0);
            let mut e = Fields::new(v.bytes()?);
            while let Some((k, v)) = e.next()? {
                match k {
                    1 => name = v.str()?,
                    2 => count = v.i64()? as i32,
                    _ => {}
                }
            }
            return Ok(Some((name, count)));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_read_back() {
        let cfg = ResourceGroupConfig { requests: 2, limits: 4, transfer_from: &["a"], transfer_to: &["b", "c"] };
        let mut group = Vec::new();
        proto::bytes(&mut group, 1, b"rg1");
        proto::uint(&mut group, 2, 2);
        proto::uint(&mut group, 3, 1);
        for (c, n) in [("x", 1u64), ("y", 2)] {
            proto::message(&mut group, 4, |b| {
                proto::bytes(b, 1, c.as_bytes());
                proto::uint(b, 2, n);
                Ok(())
            })
            .unwrap();
        }
        cfg.write(&mut group, 7).unwrap();
        let mut resp = Vec::new();
        proto::bytes(&mut resp, 2, &group);
        let g = ResourceGroup::read(&resp).unwrap();
        assert_eq!((g.name, g.capacity, g.available_nodes, g.requests, g.limits), ("rg1", 2, 1, 2, 4));
        let mut l = g.loaded_replicas();
        assert_eq!(l.next().unwrap(), Some(("x", 1)));
        assert_eq!(l.next().unwrap(), Some(("y", 2)));
        assert_eq!(l.next().unwrap(), None);
        assert!(ResourceGroup::read(&[]).is_err());
        for cut in 0..resp.len() {
            if let Ok(g) = ResourceGroup::read(&resp[..cut]) {
                let mut l = g.loaded_replicas();
                while let Ok(Some(_)) = l.next() {}
            }
        }
    }
}
