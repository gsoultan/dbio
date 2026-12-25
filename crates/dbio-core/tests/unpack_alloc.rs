//! A warm buffer that unpacked bodies land in does not grow for one a
//! little longer than the longest so far, such as an answer whose timing
//! gains a digit. Counted with a global allocator.

use dbio_core::{gzip, snappy, zlib, zstd};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

fn counted() {
    let _ = ALLOCS.try_with(|a| a.set(a.get() + 1));
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        counted();
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        counted();
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

/// An answer as Elasticsearch gives it, its search having taken `took` ms.
fn body(took: u32) -> Vec<u8> {
    let hits: String = (0..100).map(|i| format!(r#"{{"_id":"doc-{i}","_source":{{"n":{i}}}}},"#)).collect();
    format!(r#"{{"took":{took},"hits":[{hits}]}}"#).into_bytes()
}

/// Unpacks the quick answer to warm up, then counts what the slow one, two
/// bytes longer, allocates.
fn check(what: &str, pack: impl Fn(&[u8]) -> Vec<u8>, mut unpack: impl FnMut(&[u8], usize, &mut Vec<u8>)) {
    let (quick, slow) = (body(9), body(100));
    assert_eq!(slow.len(), quick.len() + 2);
    let (zq, zs) = (pack(&quick), pack(&slow));
    let mut out = Vec::new();
    for _ in 0..3 {
        out.clear();
        unpack(&zq, quick.len(), &mut out);
    }
    assert_eq!(out, quick);
    out.clear();
    let before = ALLOCS.with(Cell::get);
    unpack(&zs, slow.len(), &mut out);
    let n = ALLOCS.with(Cell::get) - before;
    assert_eq!(out, slow);
    assert_eq!(n, 0, "{what}");
}

#[test]
fn a_slightly_longer_body_allocates_nothing() {
    let packed = |f: fn(&[u8], &mut Vec<u8>)| {
        move |b: &[u8]| {
            let mut z = Vec::new();
            f(b, &mut z);
            z
        }
    };
    check("gzip", packed(|b, z| gzip::Gzip::new().pack(b, z)), |z, n, out| gzip::gunzip(z, n, out).unwrap());
    check("zlib", packed(zlib::store), |z, n, out| zlib::inflate(z, n, out).unwrap());
    check("snappy", packed(|b, z| snappy::compress(b, z, &mut Vec::new())), |z, n, out| {
        snappy::decompress(z, n, out).unwrap();
    });
    let mut d = zstd::Decoder::new();
    check("zstd", packed(zstd::store), |z, n, out| d.decompress(z, n, out).unwrap());
}
