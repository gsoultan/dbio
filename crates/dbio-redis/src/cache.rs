//! Client-side caching: replies kept on the client, dropped when the server
//! says their key changed.
//!
//! `CLIENT TRACKING ON` has the server remember the keys this connection
//! read and send an `invalidate` push, on the same connection, when one
//! changes. A cached command is answered from memory once the pushes that
//! have arrived are read; a command the cache does not hold goes to the
//! server and its reply is kept.

use crate::resp::Reply;
use std::collections::{HashMap, VecDeque};

/// One cached reply: the command as it was encoded, and its reply's RESP.
struct Entry {
    cmd: Vec<u8>,
    reply: Vec<u8>,
}

/// How the cache has done.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    /// Commands answered from the cache.
    pub hits: u64,
    /// Commands sent to the server and their replies kept.
    pub misses: u64,
    /// Replies dropped because the server said their key changed.
    pub invalidations: u64,
    /// Replies dropped to stay within the cache's size.
    pub evictions: u64,
    /// Replies held now.
    pub entries: usize,
}

pub(crate) struct Cache {
    /// The replies of each key's commands.
    map: HashMap<Vec<u8>, Vec<Entry>>,
    /// Keys in the order they were first cached, for eviction; some may
    /// have gone already.
    order: VecDeque<Vec<u8>>,
    entries: usize,
    cap: usize,
    /// The largest reply kept.
    max_reply: usize,
    pub(crate) stats: CacheStats,
}

impl Cache {
    pub(crate) fn new(cap: usize, max_reply: usize) -> Self {
        Cache {
            map: HashMap::new(),
            order: VecDeque::new(),
            entries: 0,
            cap: cap.max(1),
            max_reply,
            stats: CacheStats::default(),
        }
    }

    /// The reply cached for the encoded command `cmd` on `key`.
    #[inline]
    pub(crate) fn get(&mut self, key: &[u8], cmd: &[u8]) -> Option<&[u8]> {
        self.map.get(key).and_then(|v| v.iter().find(|e| e.cmd == cmd)).map(|e| e.reply.as_slice())
    }

    /// Keeps a reply, evicting the oldest keys' replies past the size.
    pub(crate) fn put(&mut self, key: &[u8], cmd: &[u8], reply: &[u8]) {
        self.stats.misses += 1;
        if reply.len() > self.max_reply || matches!(reply.first(), Some(b'-' | b'!')) {
            return;
        }
        while self.entries >= self.cap {
            let Some(old) = self.order.pop_front() else { break };
            if let Some(v) = self.map.remove(&old) {
                self.entries -= v.len();
                self.stats.evictions += v.len() as u64;
            }
        }
        let e = Entry { cmd: cmd.to_vec(), reply: reply.to_vec() };
        match self.map.get_mut(key) {
            Some(v) => v.push(e),
            None => {
                self.map.insert(key.to_vec(), vec![e]);
                self.order.push_back(key.to_vec());
                if self.order.len() > 2 * self.cap + 16 {
                    // Keys invalidated since: the queue is rebuilt from
                    // the keys still held.
                    let map = &self.map;
                    self.order.retain(|k| map.contains_key(k));
                }
            }
        }
        self.entries += 1;
        self.stats.entries = self.entries;
    }

    /// Applies a push, if it is an `invalidate`: whether it was one.
    pub(crate) fn invalidate(&mut self, push: &[u8]) -> bool {
        let r = Reply::new(push);
        if r.get(0).and_then(|k| k.as_bytes()) != Some(b"invalidate") {
            return false;
        }
        match r.get(1) {
            // A null: everything (FLUSHALL, or the server's table full).
            Some(keys) if keys.is_null() => self.clear(),
            Some(keys) => {
                for k in keys.iter() {
                    if let Some(v) = k.as_bytes().and_then(|k| self.map.remove(k)) {
                        self.entries -= v.len();
                        self.stats.invalidations += v.len() as u64;
                    }
                }
            }
            None => self.clear(),
        }
        self.stats.entries = self.entries;
        true
    }

    pub(crate) fn clear(&mut self) {
        self.stats.invalidations += self.entries as u64;
        self.map.clear();
        self.order.clear();
        self.entries = 0;
        self.stats.entries = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_evicts_and_invalidates() {
        let mut c = Cache::new(2, 100);
        c.put(b"a", b"GET a", b"$1\r\n1\r\n");
        c.put(b"a", b"STRLEN a", b":1\r\n");
        assert_eq!(c.get(b"a", b"GET a"), Some(&b"$1\r\n1\r\n"[..]));
        assert_eq!(c.get(b"a", b"GET b"), None);
        // Full: the oldest key's replies go.
        c.put(b"b", b"GET b", b"$1\r\n2\r\n");
        assert_eq!(c.get(b"a", b"GET a"), None);
        assert_eq!(c.stats.evictions, 2);
        assert!(c.invalidate(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nb\r\n"));
        assert_eq!(c.get(b"b", b"GET b"), None);
        assert!(!c.invalidate(b">3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$1\r\nx\r\n"));
        c.put(b"c", b"GET c", b"$1\r\n3\r\n");
        assert!(c.invalidate(b">2\r\n$10\r\ninvalidate\r\n_\r\n"));
        assert_eq!(c.stats.entries, 0);
        // Errors and large replies are not kept.
        c.put(b"d", b"GET d", b"-ERR x\r\n");
        c.put(b"d", b"GET d", &[b'x'; 200]);
        assert_eq!(c.get(b"d", b"GET d"), None);
        for i in 0..1000u32 {
            let k = i.to_string();
            c.put(k.as_bytes(), b"x", b":1\r\n");
            c.invalidate(format!(">2\r\n$10\r\ninvalidate\r\n*1\r\n${}\r\n{k}\r\n", k.len()).as_bytes());
        }
        assert!(c.order.len() <= 2 * 2 + 16 + 1);
    }
}
