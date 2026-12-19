//! Once warm, reading stream entries (with and without a consumer group,
//! acknowledged) and keyspace events allocates nothing. Counted with a
//! global allocator; skipped unless REDIS_URL is set.

use dbio_redis::cdc::{EntryOptions, Event, KeyspaceOptions};
use dbio_redis::{Conn, EntryStream};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

/// Adds `n` entries in one pipeline.
fn add(c: &mut Conn, stream: &str, n: u32) {
    let mut p = c.pipeline().unwrap();
    for i in 0..n {
        p.cmd(&("XADD", stream, "*", "n", i, "v", "0123456789abcdef"));
    }
    p.send().unwrap().finish().unwrap();
}

/// Reads `n` entries, acknowledging each read in a group; a sum of what
/// was read.
fn read(s: &mut EntryStream, n: usize) -> usize {
    let (mut got, mut sum) = (0, 0);
    while got < n {
        match s.next_timeout(Duration::from_secs(5)).unwrap().expect("entries in time") {
            Event::Change(e) => {
                got += 1;
                sum += e.field("v").and_then(|v| v.as_bytes()).map_or(0, <[u8]>::len);
                sum += e.id().seq as usize & 1;
            }
            Event::Commit(c) => sum += c.ids().count(),
        }
        s.ack();
    }
    sum
}

fn counted<T>(f: impl FnOnce() -> T) -> (T, u64) {
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    let r = f();
    ON.store(false, Ordering::SeqCst);
    (r, ALLOCS.load(Ordering::SeqCst))
}

// One test, so the counter sees one thread only.
#[test]
fn cdc_allocates_nothing() {
    let Some(url) = std::env::var("REDIS_URL").ok().filter(|u| !u.is_empty()) else { return };
    for proto in ["3", "2"] {
        let u = format!("{url}{}protocol={proto}", if url.contains('?') { '&' } else { '?' });
        let mut c = Conn::connect(&url).unwrap();
        let (a, b) = (format!("dbio:cdcalloc:a:{proto}"), format!("dbio:cdcalloc:b:{proto}"));
        c.del(&(&a, &b)).unwrap();

        // XREAD of two streams.
        let mut opts = EntryOptions::new(&[&a, &b]);
        opts.count(100).block(Duration::from_millis(50));
        let mut s = Conn::connect(&u).unwrap().entry_stream(&opts).unwrap();
        add(&mut c, &a, 300);
        add(&mut c, &b, 300);
        read(&mut s, 600);
        add(&mut c, &a, 150);
        add(&mut c, &b, 150);
        let (_, n) = counted(|| read(&mut s, 300));
        assert_eq!(n, 0, "xread, resp{proto}");

        // XREADGROUP, acknowledged as it goes.
        let mut opts = EntryOptions::new(&[&a, &b]);
        opts.group("g", "c").create_group().count(100).block(Duration::from_millis(50));
        let mut g = Conn::connect(&u).unwrap().entry_stream(&opts).unwrap();
        add(&mut c, &a, 300);
        add(&mut c, &b, 300);
        read(&mut g, 600);
        add(&mut c, &a, 150);
        add(&mut c, &b, 150);
        let (_, n) = counted(|| read(&mut g, 300));
        assert_eq!(n, 0, "xreadgroup, resp{proto}");
        g.close().unwrap();
        let pending: dbio_redis::Reply = c.cmd(&("XPENDING", &a, "g")).unwrap();
        assert_eq!(pending.get(0).and_then(|p| p.as_i64()), Some(0));

        // Keyspace events.
        let k = format!("dbio:cdcalloc:ks:{proto}");
        let mut ko = KeyspaceOptions::new();
        ko.pattern(&format!("{k}*")).configure("KA");
        let mut ks = Conn::connect(&u).unwrap().keyspace_stream(&ko).unwrap();
        for round in 0..2 {
            let mut p = c.pipeline().unwrap();
            for i in 0..100 {
                p.cmd(&("SET", &k, i));
            }
            p.send().unwrap().finish().unwrap();
            let (sum, n) = counted(|| {
                let mut sum = 0;
                for _ in 0..100 {
                    let e = ks.next().unwrap();
                    sum += e.key().len() + e.event().len();
                }
                sum
            });
            assert!(sum > 0);
            if round == 1 {
                assert_eq!(n, 0, "keyspace, resp{proto}");
            }
        }
        c.del(&(&a, &b, &k)).unwrap();
    }
}
