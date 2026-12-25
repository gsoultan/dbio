//! Encoding helpers over `Vec<u8>`.
//!
//! A driver keeps one write buffer per connection and clears it between
//! messages, so after the first few operations its capacity covers every
//! message and these calls never allocate.

/// Buffers up to this size are given room to a power of two.
const ROUNDED: usize = 1 << 20;

/// Makes room in `out` for the `n` bytes a body unpacks to, with some to
/// spare: answers to one request differ by a few bytes (a timing or a
/// counter gains a digit), and one a byte longer than the longest so far
/// must not grow a warm buffer. Larger bodies get just what they need, as
/// their buffers are not held.
pub(crate) fn room(out: &mut Vec<u8>, n: usize) {
    let need = out.len().saturating_add(n);
    if out.capacity() < need {
        let want = if need <= ROUNDED { need.next_power_of_two() } else { need };
        out.reserve(want - out.len());
    }
}

/// Big- and little-endian writers on a growable byte buffer.
pub trait BufMut {
    /// Appends one byte.
    fn put_u8(&mut self, v: u8);
    /// Appends a big-endian `i16`.
    fn put_i16(&mut self, v: i16);
    /// Appends a big-endian `i32`.
    fn put_i32(&mut self, v: i32);
    /// Appends a big-endian `i64`.
    fn put_i64(&mut self, v: i64);
    /// Appends a little-endian `u16`.
    fn put_u16_le(&mut self, v: u16);
    /// Appends a little-endian `u32`.
    fn put_u32_le(&mut self, v: u32);
    /// Appends a little-endian `u64`.
    fn put_u64_le(&mut self, v: u64);
    /// Appends the bytes and a terminating NUL.
    fn put_cstr(&mut self, s: &[u8]);
    /// Reserves four bytes for a big-endian length and returns where they are.
    fn reserve_len(&mut self) -> usize;
    /// Writes into the four bytes at `at` the length of everything from `at`
    /// to the end, those four bytes included, as the PostgreSQL protocol
    /// counts a message.
    fn patch_len(&mut self, at: usize);
    /// Overwrites the four bytes at `at` with `n`, big-endian; does nothing
    /// if they are not all there.
    fn set_i32_at(&mut self, at: usize, n: i32);
}

impl BufMut for Vec<u8> {
    #[inline(always)]
    fn put_u8(&mut self, v: u8) {
        self.push(v);
    }
    #[inline(always)]
    fn put_i16(&mut self, v: i16) {
        self.extend_from_slice(&v.to_be_bytes());
    }
    #[inline(always)]
    fn put_i32(&mut self, v: i32) {
        self.extend_from_slice(&v.to_be_bytes());
    }
    #[inline(always)]
    fn put_i64(&mut self, v: i64) {
        self.extend_from_slice(&v.to_be_bytes());
    }
    #[inline(always)]
    fn put_u16_le(&mut self, v: u16) {
        self.extend_from_slice(&v.to_le_bytes());
    }
    #[inline(always)]
    fn put_u32_le(&mut self, v: u32) {
        self.extend_from_slice(&v.to_le_bytes());
    }
    #[inline(always)]
    fn put_u64_le(&mut self, v: u64) {
        self.extend_from_slice(&v.to_le_bytes());
    }
    #[inline(always)]
    fn put_cstr(&mut self, s: &[u8]) {
        self.extend_from_slice(s);
        self.push(0);
    }
    #[inline(always)]
    fn reserve_len(&mut self) -> usize {
        let at = self.len();
        self.extend_from_slice(&[0; 4]);
        at
    }
    #[inline(always)]
    fn set_i32_at(&mut self, at: usize, n: i32) {
        if let Some(slot) = self.get_mut(at..at + 4) {
            slot.copy_from_slice(&n.to_be_bytes());
        }
    }
    #[inline(always)]
    fn patch_len(&mut self, at: usize) {
        let n = (self.len() - at) as i32;
        // `at` came from `reserve_len`, so the four bytes are there.
        if let Some(slot) = self.get_mut(at..at + 4) {
            slot.copy_from_slice(&n.to_be_bytes());
        }
    }
}

/// A cursor over a received message body. Every read is bounds-checked and
/// fails with `None` instead of panicking, so a hostile or broken peer cannot
/// crash the process with a short message.
#[derive(Clone, Copy, Debug)]
pub struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    /// A reader over `buf`.
    #[inline(always)]
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }
    /// What has not been read yet.
    #[inline(always)]
    pub fn rest(&self) -> &'a [u8] {
        self.buf
    }
    /// Whether everything has been read.
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
    /// Reads one byte.
    #[inline(always)]
    pub fn u8(&mut self) -> Option<u8> {
        let (&b, rest) = self.buf.split_first()?;
        self.buf = rest;
        Some(b)
    }
    /// Reads a big-endian `i16`.
    #[inline(always)]
    pub fn i16(&mut self) -> Option<i16> {
        self.array::<2>().map(i16::from_be_bytes)
    }
    /// Reads a big-endian `i32`.
    #[inline(always)]
    pub fn i32(&mut self) -> Option<i32> {
        self.array::<4>().map(i32::from_be_bytes)
    }
    /// Reads a big-endian `u32`.
    #[inline(always)]
    pub fn u32(&mut self) -> Option<u32> {
        self.array::<4>().map(u32::from_be_bytes)
    }
    /// Reads a big-endian `i64`.
    #[inline(always)]
    pub fn i64(&mut self) -> Option<i64> {
        self.array::<8>().map(i64::from_be_bytes)
    }
    /// Reads `N` bytes as an array.
    #[inline(always)]
    pub fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.buf.split_first_chunk::<N>()?;
        self.buf = rest;
        Some(*head)
    }
    /// Reads `n` bytes.
    #[inline(always)]
    pub fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        if n > self.buf.len() {
            return None;
        }
        let (head, rest) = self.buf.split_at(n);
        self.buf = rest;
        Some(head)
    }
    /// Reads up to a NUL, which is consumed and not returned.
    #[inline]
    pub fn cstr(&mut self) -> Option<&'a [u8]> {
        let end = self.buf.iter().position(|&b| b == 0)?;
        let (s, rest) = self.buf.split_at(end);
        self.buf = rest.get(1..).unwrap_or_default();
        Some(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths_and_reads() {
        let mut b = Vec::new();
        b.put_u8(b'Q');
        let at = b.reserve_len();
        b.put_cstr(b"SELECT 1");
        b.patch_len(at);
        assert_eq!(&b[1..5], &13i32.to_be_bytes());
        let mut r = Reader::new(&b[5..]);
        assert_eq!(r.cstr(), Some(&b"SELECT 1"[..]));
        assert!(r.is_empty());
        assert_eq!(r.i32(), None);
        assert_eq!(r.cstr(), None);
    }
}
