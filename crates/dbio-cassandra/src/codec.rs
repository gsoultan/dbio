//! What reading commit log segments needs besides LZ4: CRC-32 (IEEE), raw
//! Snappy blocks, and zlib (inflate), each decoding into a buffer of the
//! length the segment states, never past it.

/// The CRC-32 (IEEE) table.
static CRC_TABLE: [u32; 256] = {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { 0xedb8_8320 ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        #[allow(clippy::indexing_slicing)]
        {
            // i < 256: the table's length.
            t[i] = c;
        }
        i += 1;
    }
    t
};

/// Continues a CRC-32 (IEEE) over `b`.
pub(crate) fn crc32(crc: u32, b: &[u8]) -> u32 {
    let mut c = !crc;
    for &x in b {
        c = CRC_TABLE.get(((c ^ u32::from(x)) & 0xff) as usize).copied().unwrap_or(0) ^ (c >> 8);
    }
    !c
}

/// The CRC Cassandra keeps of ints: each one's big-endian bytes.
pub(crate) fn crc_ints(crc: u32, vs: &[u32]) -> u32 {
    vs.iter().fold(crc, |c, v| crc32(c, &v.to_be_bytes()))
}

/// Decodes a raw Snappy block into `out`, which must come to `n` bytes.
pub(crate) fn snappy(src: &[u8], n: usize, out: &mut Vec<u8>) -> Result<(), ()> {
    let mut r = src;
    let mut size = 0u64;
    let mut shift = 0;
    loop {
        let (&c, rest) = r.split_first().ok_or(())?;
        r = rest;
        if shift > 35 {
            return Err(());
        }
        size |= u64::from(c & 0x7f) << shift;
        shift += 7;
        if c < 0x80 {
            break;
        }
    }
    if size != n as u64 {
        return Err(());
    }
    out.clear();
    out.reserve(n);
    while let Some((&tag, rest)) = r.split_first() {
        r = rest;
        let (len, off) = match tag & 3 {
            0 => {
                let mut len = usize::from(tag >> 2);
                if len >= 60 {
                    let k = len - 59;
                    let b = r.get(..k).ok_or(())?;
                    len = b.iter().rev().fold(0usize, |a, &x| a << 8 | usize::from(x));
                    r = r.get(k..).ok_or(())?;
                }
                let len = len + 1;
                if out.len() + len > n {
                    return Err(());
                }
                out.extend_from_slice(r.get(..len).ok_or(())?);
                r = r.get(len..).ok_or(())?;
                continue;
            }
            1 => {
                let (&b, rest) = r.split_first().ok_or(())?;
                r = rest;
                (4 + usize::from(tag >> 2 & 7), usize::from(tag >> 5) << 8 | usize::from(b))
            }
            2 => {
                let b = r.get(..2).ok_or(())?;
                r = r.get(2..).ok_or(())?;
                (1 + usize::from(tag >> 2), usize::from(u16::from_le_bytes(arr2(b))))
            }
            _ => {
                let b = r.get(..4).ok_or(())?;
                r = r.get(4..).ok_or(())?;
                (1 + usize::from(tag >> 2), u32::from_le_bytes(arr4(b)) as usize)
            }
        };
        copy_back(out, off, len, n)?;
    }
    if out.len() != n { Err(()) } else { Ok(()) }
}

/// Appends `len` bytes from `off` back in `out`, which may overlap what
/// they append.
fn copy_back(out: &mut Vec<u8>, off: usize, len: usize, n: usize) -> Result<(), ()> {
    if off == 0 || off > out.len() || out.len() + len > n {
        return Err(());
    }
    let start = out.len() - off;
    for k in 0..len {
        let b = out.get(start + k).copied().ok_or(())?;
        out.push(b);
    }
    Ok(())
}

/// The first four bytes of `b`, zero if it is shorter.
pub(crate) fn arr4(b: &[u8]) -> [u8; 4] {
    b.get(..4).and_then(|s| s.try_into().ok()).unwrap_or_default()
}

/// The first two bytes of `b`, zero if it is shorter.
pub(crate) fn arr2(b: &[u8]) -> [u8; 2] {
    b.get(..2).and_then(|s| s.try_into().ok()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc() {
        assert_eq!(crc32(0, b"123456789"), 0xcbf4_3926);
        assert_eq!(crc32(crc32(0, b"1234"), b"56789"), 0xcbf4_3926);
    }

    #[test]
    fn snappy_blocks() {
        // "abcabcabcXYZ": a literal, a copy of 6 from 3 back, a literal.
        let src = [12, 0x08, b'a', b'b', b'c', 0x09, 3, 0x08, b'X', b'Y', b'Z'];
        let mut out = Vec::new();
        snappy(&src, 12, &mut out).unwrap();
        assert_eq!(out, b"abcabcabcXYZ");
        for bad in [&src[..5], &[13, 0][..], &[12, 0x09, 3][..]] {
            assert!(snappy(bad, 12, &mut out).is_err());
        }
    }
}
