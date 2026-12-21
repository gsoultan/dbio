//! The native protocol's constants and its encoding helpers.

/// The client's protocol revision. The connection speaks the lower of this
/// and the server's. 54465 has everything the driver uses, query
/// parameters, the hello addendum and sparse columns among them, and
/// nothing it would have to decode and throw away, such as the chunked
/// packets and the server settings of later revisions.
pub(crate) const REVISION: u64 = 54465;

// Revisions at which a field joins a message.
pub(crate) const REV_SERVER_TIMEZONE: u64 = 54058;
pub(crate) const REV_QUOTA_KEY_IN_CLIENT: u64 = 54060;
pub(crate) const REV_SERVER_DISPLAY_NAME: u64 = 54372;
pub(crate) const REV_VERSION_PATCH: u64 = 54401;
pub(crate) const REV_CLIENT_WRITE_INFO: u64 = 54420;
pub(crate) const REV_INTERSERVER_SECRET: u64 = 54441;
pub(crate) const REV_OPEN_TELEMETRY: u64 = 54442;
pub(crate) const REV_DISTRIBUTED_DEPTH: u64 = 54448;
pub(crate) const REV_INITIAL_QUERY_START: u64 = 54449;
pub(crate) const REV_PARALLEL_REPLICAS: u64 = 54453;
pub(crate) const REV_CUSTOM_SERIALIZATION: u64 = 54454;
pub(crate) const REV_ADDENDUM: u64 = 54458;
pub(crate) const REV_PARAMETERS: u64 = 54459;
pub(crate) const REV_ELAPSED_IN_PROGRESS: u64 = 54460;
pub(crate) const REV_PASSWORD_RULES: u64 = 54461;
pub(crate) const REV_INTERSERVER_SECRET_V2: u64 = 54462;
pub(crate) const REV_TOTAL_BYTES_IN_PROGRESS: u64 = 54463;

/// The client's name and version, as the server's query log records them.
pub(crate) const CLIENT_NAME: &str = "dbio";
pub(crate) const VERSION_MAJOR: u64 = 0;
pub(crate) const VERSION_MINOR: u64 = 1;
pub(crate) const VERSION_PATCH: u64 = 0;

// Packets the client sends.
pub(crate) const C_HELLO: u8 = 0;
pub(crate) const C_QUERY: u8 = 1;
pub(crate) const C_DATA: u8 = 2;
pub(crate) const C_CANCEL: u8 = 3;
pub(crate) const C_PING: u8 = 4;

// Packets the server sends.
pub(crate) const S_HELLO: u64 = 0;
pub(crate) const S_DATA: u64 = 1;
pub(crate) const S_EXCEPTION: u64 = 2;
pub(crate) const S_PROGRESS: u64 = 3;
pub(crate) const S_PONG: u64 = 4;
pub(crate) const S_END_OF_STREAM: u64 = 5;
pub(crate) const S_PROFILE_INFO: u64 = 6;
pub(crate) const S_TOTALS: u64 = 7;
pub(crate) const S_EXTREMES: u64 = 8;
pub(crate) const S_LOG: u64 = 10;
pub(crate) const S_TABLE_COLUMNS: u64 = 11;
pub(crate) const S_PART_UUIDS: u64 = 12;
pub(crate) const S_PROFILE_EVENTS: u64 = 14;
pub(crate) const S_TIMEZONE_UPDATE: u64 = 17;

pub(crate) const STAGE_COMPLETE: u64 = 2;
pub(crate) const QUERY_KIND_INITIAL: u8 = 1;
pub(crate) const INTERFACE_TCP: u8 = 1;
pub(crate) const SETTING_IMPORTANT: u64 = 1;
pub(crate) const SETTING_CUSTOM: u64 = 2;

// Compressed frames: a CityHash128 of the rest, then the method, the
// frame's size with its 9-byte header, the size uncompressed, the data.
pub(crate) const FRAME_CHECKSUM: usize = 16;
pub(crate) const FRAME_HEADER: usize = 9;
pub(crate) const METHOD_NONE: u8 = 0x02;
pub(crate) const METHOD_LZ4: u8 = 0x82;
pub(crate) const METHOD_ZSTD: u8 = 0x90;
/// How much of a block one frame the driver sends holds, as the server's
/// own frames hold.
pub(crate) const MAX_FRAME: usize = 1 << 20;

#[inline(always)]
pub(crate) fn put_uvarint(b: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        b.push(v as u8 | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}

#[inline(always)]
pub(crate) fn put_str(b: &mut Vec<u8>, s: &[u8]) {
    put_uvarint(b, s.len() as u64);
    b.extend_from_slice(s);
}

/// Reads a uvarint from the front of `b`: its value and length, or `None`
/// if `b` ends first, or `Some(Err)` if it runs past ten bytes.
#[inline(always)]
pub(crate) fn uvarint(b: &[u8]) -> Option<Result<(u64, usize), ()>> {
    let mut v = 0u64;
    for (i, &c) in b.iter().enumerate() {
        if i == 10 {
            return Some(Err(()));
        }
        v |= ((c & 0x7f) as u64) << (7 * i as u32).min(63);
        if c < 0x80 {
            if i == 9 && c > 1 {
                return Some(Err(()));
            }
            return Some(Ok((v, i + 1)));
        }
    }
    if b.len() >= 10 { Some(Err(())) } else { None }
}

/// A block's header fields, which the driver has no use for: is_overflows
/// false, bucket_num -1, then the end.
pub(crate) fn put_block_info(b: &mut Vec<u8>) {
    b.extend_from_slice(&[1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0]);
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn uvarints() {
        for v in [0u64, 1, 127, 128, 300, u32::MAX as u64, u64::MAX] {
            let mut b = Vec::new();
            put_uvarint(&mut b, v);
            assert_eq!(uvarint(&b), Some(Ok((v, b.len()))));
            assert_eq!(uvarint(&b[..b.len() - 1]), None);
        }
        assert_eq!(uvarint(&[0xff; 11]), Some(Err(())));
        assert_eq!(uvarint(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02]), Some(Err(())));
    }
}
