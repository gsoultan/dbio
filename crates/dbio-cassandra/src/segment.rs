//! Native protocol v5's outer framing: after the STARTUP exchange every
//! envelope (a v4 frame, version 5) travels in segments of at most 128 KiB,
//! each with a CRC24 of its header and a CRC32 of its payload, the payload
//! LZ4-compressed when the connection agreed to it.

use crate::codec::crc32;
use crate::lz4;

/// The most a segment's payload holds: 17 bits of length.
pub(crate) const PAYLOAD_MAX: usize = (1 << 17) - 1;
/// A plain segment's header, and a compressed one's.
pub(crate) const HEAD_PLAIN: usize = 6;
pub(crate) const HEAD_LZ4: usize = 8;
pub(crate) const TRAILER: usize = 4;

const CRC24_INIT: u32 = 0x87_5060;
const CRC24_POLY: u32 = 0x197_4F0B;
/// What Cassandra's CRC32 of a payload starts from: these bytes first.
const CRC32_SEED: [u8; 4] = [0xFA, 0x2D, 0x55, 0xCA];

/// The CRC24 of a header's first `len` bytes, held little-endian in `v`.
pub(crate) fn crc24(mut v: u64, len: usize) -> u32 {
    let mut crc = CRC24_INIT;
    for _ in 0..len {
        crc ^= ((v & 0xff) as u32) << 16;
        v >>= 8;
        for _ in 0..8 {
            crc <<= 1;
            if crc & 0x100_0000 != 0 {
                crc ^= CRC24_POLY;
            }
        }
    }
    crc & 0xff_ffff
}

/// The CRC32 of a payload.
#[inline]
pub(crate) fn payload_crc(b: &[u8]) -> u32 {
    crc32(crc32(0, &CRC32_SEED), b)
}

/// Writes `src`, one or more whole envelopes, as segments after what `out`
/// holds. With `lz` (the compressor's table), each payload goes compressed
/// when that makes it smaller.
pub(crate) fn write(out: &mut Vec<u8>, src: &[u8], mut lz: Option<&mut [u32]>) {
    let whole = src.len() <= PAYLOAD_MAX;
    for chunk in src.chunks(PAYLOAD_MAX) {
        match lz.as_deref_mut() {
            None => {
                let mut h = chunk.len() as u64;
                if whole {
                    h |= 1 << 17;
                }
                let h = h | (u64::from(crc24(h, 3)) << 24);
                out.extend_from_slice(h.to_le_bytes().get(..HEAD_PLAIN).unwrap_or_default());
                out.extend_from_slice(chunk);
                out.extend_from_slice(&payload_crc(chunk).to_le_bytes());
            }
            Some(table) => {
                let at = out.len();
                out.extend_from_slice(&[0; HEAD_LZ4]);
                lz4::encode(out, chunk, table);
                let mut clen = out.len() - at - HEAD_LZ4;
                let mut ulen = chunk.len();
                if clen >= chunk.len() {
                    // Compressing did not pay: the payload goes as it is.
                    out.truncate(at + HEAD_LZ4);
                    out.extend_from_slice(chunk);
                    clen = chunk.len();
                    ulen = 0;
                }
                let mut h = clen as u64 | ((ulen as u64) << 17);
                if whole {
                    h |= 1 << 34;
                }
                let h = h | (u64::from(crc24(h, 5)) << 40);
                if let Some(head) = out.get_mut(at..at + HEAD_LZ4) {
                    head.copy_from_slice(&h.to_le_bytes());
                }
                let crc = payload_crc(out.get(at + HEAD_LZ4..).unwrap_or_default());
                out.extend_from_slice(&crc.to_le_bytes());
            }
        }
    }
}

/// A segment's header, read: its payload's length as sent, and as it
/// decodes (0: not compressed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub(crate) len: usize,
    pub(crate) ulen: usize,
}

/// Reads a segment's header from `b`, which holds at least its length;
/// `None` is a header whose CRC is wrong.
pub(crate) fn read_head(b: &[u8], lz4: bool) -> Option<Head> {
    if lz4 {
        let h = u64::from_le_bytes(b.get(..HEAD_LZ4)?.try_into().ok()?);
        let body = h & 0xff_ffff_ffff;
        if crc24(body, 5) != (h >> 40) as u32 {
            return None;
        }
        Some(Head { len: (body & PAYLOAD_MAX as u64) as usize, ulen: ((body >> 17) & PAYLOAD_MAX as u64) as usize })
    } else {
        let mut v = [0u8; 8];
        v.get_mut(..HEAD_PLAIN)?.copy_from_slice(b.get(..HEAD_PLAIN)?);
        let h = u64::from_le_bytes(v);
        let body = h & 0xff_ffff;
        if crc24(body, 3) != (h >> 24) as u32 {
            return None;
        }
        Some(Head { len: (body & PAYLOAD_MAX as u64) as usize, ulen: 0 })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let mut table = vec![0u32; lz4::TABLE];
        for size in [0usize, 1, 100, PAYLOAD_MAX, PAYLOAD_MAX + 1, 3 * PAYLOAD_MAX + 7] {
            let src: Vec<u8> = (0..size).map(|i| (i % 7) as u8).collect();
            for lz in [false, true] {
                let mut out = Vec::new();
                write(&mut out, &src, if lz { Some(&mut table) } else { None });
                let mut back = Vec::new();
                let mut b = &out[..];
                while !b.is_empty() {
                    let h = read_head(b, lz).unwrap();
                    let hl = if lz { HEAD_LZ4 } else { HEAD_PLAIN };
                    let p = &b[hl..hl + h.len];
                    assert_eq!(payload_crc(p), u32::from_le_bytes(b[hl + h.len..hl + h.len + 4].try_into().unwrap()));
                    if h.ulen == 0 {
                        back.extend_from_slice(p);
                    } else {
                        let at = back.len();
                        back.resize(at + h.ulen, 0);
                        lz4::decode(&mut back[at..], p).unwrap();
                    }
                    b = &b[hl + h.len + 4..];
                }
                assert_eq!(back, src, "{size} {lz}");
            }
        }
    }

    #[test]
    fn a_broken_header_is_caught() {
        let mut out = Vec::new();
        write(&mut out, b"hello", None);
        for i in 0..HEAD_PLAIN {
            let mut b = out.clone();
            b[i] ^= 0x10;
            assert!(read_head(&b, false).is_none(), "{i}");
        }
        assert!(read_head(&out[..3], false).is_none());
        assert!(read_head(&out[..5], true).is_none());
    }
}
