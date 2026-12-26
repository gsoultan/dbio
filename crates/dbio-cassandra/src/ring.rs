//! Where a partition lives: Murmur3 tokens, the token ring, the replicas
//! each keyspace's replication places on it, ScyllaDB's shards and tablets,
//! and the order a request tries the nodes in. Plain data, no I/O: the
//! session feeds it what the system tables say.

use dbio_core::hash::FxHashMap;

/// Murmur3Partitioner's token of a partition key: the first half of
/// MurmurHash3_x64_128 with seed 0, as Cassandra computes it, which
/// sign-extends the bytes of the tail.
pub(crate) fn murmur3(data: &[u8]) -> i64 {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let (mut h1, mut h2) = (0u64, 0u64);
    let mut blocks = data.chunks_exact(16);
    for b in &mut blocks {
        let (lo, hi) = b.split_at(8);
        let mut k1 = u64::from_le_bytes(lo.try_into().unwrap_or([0; 8]));
        let mut k2 = u64::from_le_bytes(hi.try_into().unwrap_or([0; 8]));
        k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(27).wrapping_add(h2).wrapping_mul(5).wrapping_add(0x52dc_e729);
        k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
        h2 ^= k2;
        h2 = h2.rotate_left(31).wrapping_add(h1).wrapping_mul(5).wrapping_add(0x3849_5ab5);
    }
    let tail = blocks.remainder();
    // Java's bytes are signed: each is sign-extended before the shift.
    let sx = |i: usize| tail.get(i).map_or(0, |&b| b as i8 as i64 as u64);
    let (mut k1, mut k2) = (0u64, 0u64);
    let n = tail.len();
    for i in (8..n).rev() {
        k2 ^= sx(i) << ((i - 8) * 8);
    }
    if n > 8 {
        k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
        h2 ^= k2;
    }
    for i in (0..n.min(8)).rev() {
        k1 ^= sx(i) << (i * 8);
    }
    if n > 0 {
        k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
        h1 ^= k1;
    }
    h1 ^= data.len() as u64;
    h2 ^= data.len() as u64;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix64(h1);
    h2 = fmix64(h2);
    h1 = h1.wrapping_add(h2);
    let token = h1 as i64;
    // Long.MIN_VALUE is not a valid token; Cassandra maps it to MAX_VALUE.
    if token == i64::MIN { i64::MAX } else { token }
}

#[inline]
fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^= k >> 33;
    k
}

/// The partition key of a statement's bound values, as the partitioner
/// hashes it: the one value itself, or for a composite key each value as
/// a 2-byte length, the bytes and a zero. `values` are the encoded values,
/// each a 4-byte length and its bytes. `None` if a key value is null or
/// unset, or the indexes are not the values'.
pub(crate) fn routing_key<'a>(values: &'a [u8], count: usize, pk: &[u16], out: &'a mut Vec<u8>) -> Option<&'a [u8]> {
    // Where each value is: found by walking the lengths, at most the
    // highest index the key needs.
    let last = *pk.iter().max()? as usize;
    if last >= count {
        return None;
    }
    let value = |want: usize| -> Option<&'a [u8]> {
        let mut at = 0usize;
        for i in 0..=want {
            let len = i32::from_be_bytes(values.get(at..at + 4)?.try_into().ok()?);
            at += 4;
            if i == want {
                let len = usize::try_from(len).ok()?;
                return values.get(at..at + len);
            }
            at += usize::try_from(len).unwrap_or(0);
        }
        None
    };
    if let [only] = pk {
        return value(*only as usize);
    }
    out.clear();
    for &i in pk {
        let v = value(i as usize)?;
        out.extend_from_slice(&u16::try_from(v.len()).ok()?.to_be_bytes());
        out.extend_from_slice(v);
        out.push(0);
    }
    Some(out)
}

/// How a ScyllaDB node splits its tokens among its shards, one per CPU.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sharding {
    pub(crate) shards: u16,
    pub(crate) ignore_msb: u8,
}

impl Sharding {
    /// The shard that owns a token: the token biased to start at 0, its
    /// top bits dropped, scaled to the number of shards.
    #[inline]
    pub(crate) fn shard_of(self, token: i64) -> u16 {
        let z = (token as u64).wrapping_add(1 << 63) << (self.ignore_msb & 63);
        ((z as u128 * self.shards as u128) >> 64) as u16
    }
}

/// How a keyspace places its replicas.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Replication {
    Simple(usize),
    /// Replicas per datacenter.
    Network(Vec<(Box<str>, usize)>),
    Everywhere,
    /// Placed some other way (`LocalStrategy`, or tablets' own): the token's
    /// owner is a replica at least.
    Other,
}

impl Replication {
    /// Reads the `replication` map of `system_schema.keyspaces`.
    pub(crate) fn parse<'a>(entries: impl Iterator<Item = (&'a str, &'a str)>) -> Self {
        let mut class = "";
        let mut rf = 0usize;
        let mut dcs = Vec::new();
        for (k, v) in entries {
            // A factor may read "3/1", transient replicas after the slash.
            let n = v.split('/').next().unwrap_or("").trim().parse::<usize>().unwrap_or(0);
            match k {
                "class" => class = v.rsplit('.').next().unwrap_or(v),
                "replication_factor" => rf = n,
                _ if n > 0 => dcs.push((Box::from(k), n)),
                _ => {}
            }
        }
        match class {
            "SimpleStrategy" if rf > 0 => Replication::Simple(rf),
            "NetworkTopologyStrategy" if !dcs.is_empty() => {
                dcs.sort();
                Replication::Network(dcs)
            }
            "NetworkTopologyStrategy" if rf > 0 => Replication::Simple(rf),
            "EverywhereStrategy" => Replication::Everywhere,
            _ => Replication::Other,
        }
    }
}

/// A node as the system tables describe it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct NodeInfo {
    pub(crate) host: Box<str>,
    pub(crate) port: u16,
    pub(crate) dc: Box<str>,
    pub(crate) rack: Box<str>,
    pub(crate) id: [u8; 16],
    pub(crate) tokens: Vec<i64>,
}

/// Replicas per ring position for one way of placing them: `stride` host
/// indexes for each position, padded with `NONE`.
#[derive(Debug, Default)]
struct Placement {
    stride: usize,
    reps: Vec<u16>,
}

const NONE: u16 = u16::MAX;

/// The token ring and the replicas of each keyspace on it. Host indexes
/// are positions in the node list the ring was built from.
#[derive(Debug, Default)]
pub(crate) struct Ring {
    tokens: Vec<i64>,
    owners: Vec<u16>,
    placements: Vec<Placement>,
    by_keyspace: FxHashMap<Box<str>, u16>,
}

impl Ring {
    /// Builds the ring of `nodes` and places each keyspace's replicas.
    pub(crate) fn build(nodes: &[NodeInfo], keyspaces: &[(Box<str>, Replication)]) -> Self {
        let mut entries: Vec<(i64, u16)> = Vec::new();
        for (i, n) in nodes.iter().enumerate().take(NONE as usize) {
            entries.extend(n.tokens.iter().map(|&t| (t, i as u16)));
        }
        entries.sort_unstable();
        entries.dedup_by_key(|e| e.0);
        let mut ring = Ring {
            tokens: entries.iter().map(|e| e.0).collect(),
            owners: entries.iter().map(|e| e.1).collect(),
            ..Ring::default()
        };
        // Keyspaces replicated the same way share one placement.
        let mut seen: Vec<&Replication> = Vec::new();
        for (name, r) in keyspaces {
            let idx = match seen.iter().position(|s| *s == r) {
                Some(i) => i,
                None => {
                    seen.push(r);
                    ring.placements.push(ring.place(nodes, r));
                    seen.len() - 1
                }
            };
            ring.by_keyspace.insert(name.clone(), idx as u16);
        }
        ring
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }

    /// The position of the range a token falls in: the first token at or
    /// past it, wrapping around.
    #[inline]
    fn position(&self, token: i64) -> usize {
        let i = self.tokens.partition_point(|&t| t < token);
        if i >= self.tokens.len() { 0 } else { i }
    }

    /// The replicas of `token` in `keyspace`, the owner first; the owner
    /// alone for a keyspace placed in a way the driver does not know.
    pub(crate) fn replicas(&self, keyspace: &str, token: i64) -> &[u16] {
        if self.tokens.is_empty() {
            return &[];
        }
        let i = self.position(token);
        if let Some(p) = self.by_keyspace.get(keyspace).and_then(|&k| self.placements.get(k as usize)) {
            if p.stride > 0 {
                if let Some(reps) = p.reps.get(i * p.stride..(i + 1) * p.stride) {
                    let n = reps.iter().position(|&h| h == NONE).unwrap_or(reps.len());
                    if n > 0 {
                        return reps.get(..n).unwrap_or_default();
                    }
                }
            }
        }
        self.owners.get(i..i + 1).unwrap_or_default()
    }

    /// Computes, as Cassandra does, the replicas of each range of the ring.
    fn place(&self, nodes: &[NodeInfo], r: &Replication) -> Placement {
        let len = self.tokens.len();
        let owner = |j: usize| self.owners.get(j % len).copied().unwrap_or(NONE);
        let mut p = Placement::default();
        match r {
            Replication::Simple(rf) => {
                let distinct = nodes.len().min(*rf);
                p.stride = distinct;
                p.reps.reserve(len * distinct);
                for i in 0..len {
                    let start = p.reps.len();
                    for j in 0..len {
                        if p.reps.len() - start >= distinct {
                            break;
                        }
                        let h = owner(i + j);
                        if !p.reps.get(start..).unwrap_or_default().contains(&h) {
                            p.reps.push(h);
                        }
                    }
                    p.reps.resize(start + distinct, NONE);
                }
            }
            Replication::Network(dcs) => {
                // The nodes and racks of each datacenter bound how many
                // replicas it can hold and how many may share a rack.
                let in_ring = |h: &u16| self.owners.contains(h);
                let mut want: Vec<(usize, usize)> = Vec::with_capacity(dcs.len()); // (replicas, rack repeats)
                for (dc, rf) in dcs {
                    let members: Vec<usize> = (0..nodes.len())
                        .filter(|&h| nodes.get(h).is_some_and(|n| &n.dc == dc) && in_ring(&(h as u16)))
                        .collect();
                    let mut racks: Vec<&str> = members.iter().filter_map(|&h| nodes.get(h)).map(|n| &*n.rack).collect();
                    racks.sort_unstable();
                    racks.dedup();
                    let rf = (*rf).min(members.len());
                    want.push((rf, rf - racks.len().min(rf)));
                }
                let total: usize = want.iter().map(|w| w.0).sum();
                p.stride = total;
                if total == 0 {
                    return p;
                }
                p.reps.reserve(len * total);
                let mut left = want.clone();
                let mut racks_used: Vec<Vec<&str>> = vec![Vec::new(); dcs.len()];
                for i in 0..len {
                    let start = p.reps.len();
                    left.clone_from(&want);
                    racks_used.iter_mut().for_each(Vec::clear);
                    let mut pending = total;
                    for j in 0..len {
                        if pending == 0 {
                            break;
                        }
                        let h = owner(i + j);
                        let Some(node) = nodes.get(h as usize) else { continue };
                        let Some(d) = dcs.iter().position(|(dc, _)| *dc == node.dc) else { continue };
                        let (Some(st), Some(used)) = (left.get_mut(d), racks_used.get_mut(d)) else { continue };
                        if st.0 == 0 || p.reps.get(start..).unwrap_or_default().contains(&h) {
                            continue;
                        }
                        if !used.contains(&&*node.rack) {
                            used.push(&node.rack);
                        } else if st.1 > 0 {
                            st.1 -= 1;
                        } else {
                            continue;
                        }
                        st.0 -= 1;
                        pending -= 1;
                        p.reps.push(h);
                    }
                    p.reps.resize(start + total, NONE);
                }
            }
            Replication::Everywhere => {
                let mut all: Vec<u16> = self.owners.clone();
                all.sort_unstable();
                all.dedup();
                p.stride = all.len();
                p.reps.reserve(len * all.len());
                for _ in 0..len {
                    p.reps.extend_from_slice(&all);
                }
            }
            Replication::Other => {}
        }
        p
    }
}

/// A range of tokens of a ScyllaDB table using tablets, after `first` and
/// up to `last`, and the replicas, by host id and shard, that hold it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tablet {
    pub(crate) first: i64,
    pub(crate) last: i64,
    pub(crate) replicas: Vec<([u8; 16], u32)>,
}

/// The custom payload ScyllaDB answers a request sent to a node that holds
/// none of its tablet with.
pub(crate) const TABLET_PAYLOAD: &[u8] = b"tablets-routing-v1";

impl Tablet {
    /// Reads the payload: a tuple of the first and last tokens and a list
    /// of tuples of a host id and a shard.
    pub(crate) fn parse(b: &[u8]) -> Option<Tablet> {
        use crate::proto::Notation;
        use dbio_core::buf::Reader;
        let mut r = Reader::new(b);
        let first = i64::from_be_bytes(r.value()??.try_into().ok()?);
        let last = i64::from_be_bytes(r.value()??.try_into().ok()?);
        let list = r.value()??;
        let mut l = Reader::new(list);
        let n = usize::try_from(l.i32()?).ok()?;
        if n > list.len() / 4 {
            return None;
        }
        let mut replicas = Vec::with_capacity(n);
        for _ in 0..n {
            let mut t = Reader::new(l.value()??);
            let id: [u8; 16] = t.value()??.try_into().ok()?;
            let shard = i32::from_be_bytes(t.value()??.try_into().ok()?);
            replicas.push((id, u32::try_from(shard).ok()?));
        }
        (first < last).then_some(Tablet { first, last, replicas })
    }
}

/// The tablets learnt of each table, by keyspace and table, each list
/// sorted and none overlapping.
#[derive(Debug, Default)]
pub(crate) struct Tablets {
    map: FxHashMap<Box<str>, FxHashMap<Box<str>, Vec<Tablet>>>,
}

/// The most tablets kept for one table: a table has a few per shard of
/// the cluster, and past this they are learnt again.
const MAX_TABLETS: usize = 1 << 16;

impl Tablets {
    pub(crate) fn find(&self, keyspace: &str, table: &str, token: i64) -> Option<&Tablet> {
        let list = self.map.get(keyspace)?.get(table)?;
        let i = list.partition_point(|t| t.last < token);
        list.get(i).filter(|t| t.first < token && token <= t.last)
    }

    /// Records a tablet, replacing those it overlaps, which have moved or
    /// split.
    pub(crate) fn add(&mut self, keyspace: &str, table: &str, t: Tablet) {
        let tables = match self.map.get_mut(keyspace) {
            Some(m) => m,
            None => self.map.entry(keyspace.into()).or_default(),
        };
        let list = match tables.get_mut(table) {
            Some(l) => l,
            None => tables.entry(table.into()).or_default(),
        };
        if list.len() >= MAX_TABLETS {
            list.clear();
        }
        list.retain(|o| !(o.first < t.last && t.first < o.last));
        let i = list.partition_point(|o| o.last < t.last);
        list.insert(i, t);
    }

    /// Drops what is known of a keyspace's tables, or of one table.
    pub(crate) fn forget(&mut self, keyspace: &str, table: Option<&str>) {
        match table {
            None => {
                self.map.remove(keyspace);
            }
            Some(t) => {
                if let Some(m) = self.map.get_mut(keyspace) {
                    m.remove(t);
                }
            }
        }
    }
}

/// The most nodes one request tries.
pub(crate) const MAX_TRIES: usize = 8;

/// A node to try, and the shard there, if one owns the partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) host: u16,
    pub(crate) shard: Option<u16>,
}

/// The nodes a request tries, in order; built without allocating.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Plan {
    items: [Target; MAX_TRIES],
    len: usize,
}

impl Plan {
    pub(crate) fn push(&mut self, t: Target) {
        if self.len < MAX_TRIES && !self.contains(t.host) {
            if let Some(s) = self.items.get_mut(self.len) {
                *s = t;
            }
            self.len += 1;
        }
    }
    pub(crate) fn contains(&self, host: u16) -> bool {
        self.as_slice().iter().any(|t| t.host == host)
    }
    pub(crate) fn as_slice(&self) -> &[Target] {
        self.items.get(..self.len).unwrap_or_default()
    }
    pub(crate) fn is_full(&self) -> bool {
        self.len >= MAX_TRIES
    }

    /// Orders the targets: by `rank` (lower first), keeping the order
    /// within a rank.
    pub(crate) fn sort_by_rank(&mut self, rank: impl Fn(u16) -> u8) {
        if let Some(s) = self.items.get_mut(..self.len) {
            s.sort_by_key(|t| rank(t.host));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn murmur3_tokens() {
        // Values Cassandra's `token()` gives.
        assert_eq!(murmur3(&1i32.to_be_bytes()), -4069959284402364209);
        assert_eq!(murmur3(&2i32.to_be_bytes()), -3248873570005575792);
        assert_eq!(murmur3(b""), 0);
        // Every tail length, and more than one block, run without panic and
        // differ.
        let data: Vec<u8> = (0u8..40).map(|b| b.wrapping_mul(37) | 0x80).collect();
        let mut seen = std::collections::HashSet::new();
        for n in 0..data.len() {
            assert!(seen.insert(murmur3(&data[..n])));
        }
    }

    #[test]
    fn routing_keys() {
        let mut vals = Vec::new();
        for v in [&b"ab"[..], &b"c"[..], &b"xyz"[..]] {
            vals.extend_from_slice(&(v.len() as i32).to_be_bytes());
            vals.extend_from_slice(v);
        }
        let mut out = Vec::new();
        assert_eq!(routing_key(&vals, 3, &[2], &mut out), Some(&b"xyz"[..]));
        assert_eq!(routing_key(&vals, 3, &[1, 0], &mut out), Some(&b"\0\x01c\0\0\x02ab\0"[..]));
        assert_eq!(routing_key(&vals, 3, &[3], &mut out), None);
        assert_eq!(routing_key(&vals, 3, &[], &mut out), None);
        assert_eq!(routing_key(&vals[..5], 3, &[2], &mut out), None);
        let mut null = Vec::new();
        null.extend_from_slice(&(-1i32).to_be_bytes());
        assert_eq!(routing_key(&null, 1, &[0], &mut out), None);
    }

    #[test]
    fn shards() {
        let s = Sharding { shards: 4, ignore_msb: 12 };
        assert_eq!(s.shard_of(i64::MIN), 0);
        for t in [i64::MIN, -1, 0, 1, i64::MAX, 123456789] {
            assert!(s.shard_of(t) < 4);
        }
        assert_eq!(Sharding { shards: 1, ignore_msb: 12 }.shard_of(42), 0);
    }

    fn node(i: u8, dc: &str, rack: &str, tokens: &[i64]) -> NodeInfo {
        NodeInfo {
            host: format!("10.0.0.{i}").into(),
            port: 9042,
            dc: dc.into(),
            rack: rack.into(),
            id: [i; 16],
            tokens: tokens.to_vec(),
        }
    }

    #[test]
    fn replication_parses() {
        let r = Replication::parse(
            [("class", "org.apache.cassandra.locator.NetworkTopologyStrategy"), ("dc1", "3"), ("dc2", "2/1")]
                .into_iter(),
        );
        assert_eq!(r, Replication::Network(vec![("dc1".into(), 3), ("dc2".into(), 2)]));
        let r = Replication::parse([("class", "SimpleStrategy"), ("replication_factor", "2")].into_iter());
        assert_eq!(r, Replication::Simple(2));
        assert_eq!(Replication::parse([("class", "LocalStrategy")].into_iter()), Replication::Other);
    }

    #[test]
    fn places_replicas() {
        let nodes = [
            node(0, "dc1", "r1", &[0, 300]),
            node(1, "dc1", "r1", &[100, 400]),
            node(2, "dc1", "r2", &[200, 500]),
            node(3, "dc2", "r1", &[50, 250]),
        ];
        let ring = Ring::build(
            &nodes,
            &[
                ("simple".into(), Replication::Simple(2)),
                ("nts".into(), Replication::Network(vec![("dc1".into(), 2), ("dc2".into(), 1)])),
                ("all".into(), Replication::Everywhere),
                ("local".into(), Replication::Other),
            ],
        );
        // Token 60 falls in (50, 100]: owned by node 1.
        assert_eq!(ring.replicas("simple", 60), &[1, 2]);
        // dc1 wants two racks: node 1 (r1), then node 2 (r2); dc2 node 3.
        assert_eq!(ring.replicas("nts", 60), &[1, 2, 3]);
        // Wraps past the last token to the first.
        assert_eq!(ring.replicas("simple", 501), &[0, 3]);
        assert_eq!(ring.replicas("local", 60), &[1]);
        assert_eq!(ring.replicas("unknown", 60), &[1]);
        assert_eq!(ring.replicas("all", 60).len(), 4);
        assert!(Ring::build(&[], &[]).replicas("simple", 0).is_empty());
    }

    #[test]
    fn tablets() {
        let mut ts = Tablets::default();
        let t = |first, last| Tablet { first, last, replicas: vec![([1; 16], 0)] };
        ts.add("ks", "t", t(0, 100));
        ts.add("ks", "t", t(100, 200));
        assert_eq!(ts.find("ks", "t", 50).map(|t| t.last), Some(100));
        assert_eq!(ts.find("ks", "t", 150).map(|t| t.last), Some(200));
        assert!(ts.find("ks", "t", 0).is_none());
        // A split replaces what it overlaps.
        ts.add("ks", "t", t(0, 50));
        assert!(ts.find("ks", "t", 75).is_none());
        ts.forget("ks", Some("t"));
        assert!(ts.find("ks", "t", 150).is_none());

        let mut b = Vec::new();
        let put = |b: &mut Vec<u8>, v: &[u8]| {
            b.extend_from_slice(&(v.len() as i32).to_be_bytes());
            b.extend_from_slice(v);
        };
        put(&mut b, &(-10i64).to_be_bytes());
        put(&mut b, &10i64.to_be_bytes());
        let mut rep = Vec::new();
        put(&mut rep, &[7; 16]);
        put(&mut rep, &3i32.to_be_bytes());
        let mut list = 1i32.to_be_bytes().to_vec();
        put(&mut list, &rep);
        put(&mut b, &list);
        assert_eq!(Tablet::parse(&b), Some(Tablet { first: -10, last: 10, replicas: vec![([7; 16], 3)] }));
        for n in 0..b.len() {
            assert_eq!(Tablet::parse(&b[..n]), None);
        }
    }

    #[test]
    fn plans() {
        let mut p = Plan::default();
        for h in [3, 1, 3, 2] {
            p.push(Target { host: h, shard: None });
        }
        assert_eq!(p.as_slice().len(), 3);
        p.sort_by_rank(|h| if h == 1 { 0 } else { 1 });
        assert_eq!(p.as_slice()[0].host, 1);
        assert_eq!(p.as_slice()[1].host, 3);
    }
}
