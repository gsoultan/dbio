//! SASLprep (RFC 4013), which SCRAM-SHA-256 runs a password through, so
//! that what the client hashes is what the server hashed when the password
//! was set.

use crate::saslprep_tables::*;
use std::borrow::Cow;

// The Hangul syllables decompose and compose by arithmetic, as the Unicode
// standard defines in section 3.12.
const HANGUL_S: u32 = 0xAC00;
const HANGUL_L: u32 = 0x1100;
const HANGUL_V: u32 = 0x1161;
const HANGUL_T: u32 = 0x11A7;
const HANGUL_LN: u32 = 19;
const HANGUL_VN: u32 = 21;
const HANGUL_TN: u32 = 28;
const HANGUL_NN: u32 = HANGUL_VN * HANGUL_TN;
const HANGUL_SN: u32 = HANGUL_LN * HANGUL_NN;
const HANGUL_S_LAST: u32 = HANGUL_S + HANGUL_SN - 1;

/// Prepares a password: non-ASCII spaces become a space, the characters
/// commonly mapped to nothing go, the rest is normalized to NFKC. A
/// password SASLprep prohibits (control and private-use characters, code
/// points unassigned in Unicode 3.2, right-to-left text mixed with
/// left-to-right) is used as it is, as is one of ASCII alone, which is
/// never looked at further.
pub(crate) fn prepare(password: &str) -> Cow<'_, str> {
    if password.is_ascii() {
        return Cow::Borrowed(password);
    }
    let mut mapped: Vec<u32> = Vec::with_capacity(password.len());
    for c in password.chars() {
        let r = c as u32;
        if in_ranges(SPACE, r) {
            mapped.push(' ' as u32);
        } else if !in_ranges(NOTHING, r) {
            mapped.push(r);
        }
    }
    let prepared = nfkc(&mapped);
    if prepared.is_empty() || prepared.iter().any(|&r| in_ranges(PROHIBITED, r)) || !bidi_allowed(&prepared) {
        return Cow::Borrowed(password);
    }
    Cow::Owned(prepared.iter().filter_map(|&r| char::from_u32(r)).collect())
}

/// Whether `r` is in the sorted, disjoint `ranges`.
fn in_ranges(ranges: &[(u32, u32)], r: u32) -> bool {
    let i = ranges.partition_point(|&(_, hi)| hi < r);
    ranges.get(i).is_some_and(|&(lo, _)| lo <= r)
}

/// RFC 3454's section 6: a string with right-to-left characters has no
/// left-to-right ones, and begins and ends with a right-to-left one.
fn bidi_allowed(runes: &[u32]) -> bool {
    if !runes.iter().any(|&r| in_ranges(RAND_AL, r)) {
        return true;
    }
    if runes.iter().any(|&r| in_ranges(L, r)) {
        return false;
    }
    runes.first().is_some_and(|&r| in_ranges(RAND_AL, r)) && runes.last().is_some_and(|&r| in_ranges(RAND_AL, r))
}

/// Normalization Form KC: the full compatibility decomposition, put in
/// canonical order, then canonically composed. Written for a password:
/// short, and normalized once a login.
fn nfkc(runes: &[u32]) -> Vec<u32> {
    let mut d = Vec::with_capacity(runes.len());
    for &r in runes {
        decompose(&mut d, r);
    }
    canonical_order(&mut d);
    compose(d)
}

fn decompose(dst: &mut Vec<u32>, r: u32) {
    if (HANGUL_S..=HANGUL_S_LAST).contains(&r) {
        let i = r - HANGUL_S;
        dst.push(HANGUL_L + i / HANGUL_NN);
        dst.push(HANGUL_V + (i % HANGUL_NN) / HANGUL_TN);
        if i % HANGUL_TN != 0 {
            dst.push(HANGUL_T + i % HANGUL_TN);
        }
        return;
    }
    let Ok(i) = NFKD_RUNES.binary_search(&r) else {
        dst.push(r);
        return;
    };
    let span = match (NFKD_OFFSETS.get(i), NFKD_OFFSETS.get(i + 1)) {
        (Some(&a), Some(&b)) => NFKD_DATA.get(a as usize..b as usize),
        _ => None,
    };
    match span {
        Some(s) => dst.extend(s.chars().map(|c| c as u32)),
        None => dst.push(r),
    }
}

fn combining_class(r: u32) -> u8 {
    let i = COMBINING.partition_point(|&(_, hi, _)| hi < r);
    match COMBINING.get(i) {
        Some(&(lo, _, class)) if lo <= r => class,
        _ => 0,
    }
}

/// Sorts each run of combining marks by class, keeping the order of marks
/// of one class.
fn canonical_order(runes: &mut [u32]) {
    let mut start = 0;
    while start < runes.len() {
        if runes.get(start).is_none_or(|&r| combining_class(r) == 0) {
            start += 1;
            continue;
        }
        let mut end = start;
        while runes.get(end).is_some_and(|&r| combining_class(r) != 0) {
            end += 1;
        }
        if let Some(run) = runes.get_mut(start..end) {
            run.sort_by_key(|&r| combining_class(r));
        }
        start = end;
    }
}

/// Canonical composition: each character joined to the last starter before
/// it, unless something between them blocks it, which a starter or a mark
/// of the same or a higher class does.
fn compose(runes: Vec<u32>) -> Vec<u32> {
    let mut out: Vec<u32> = Vec::with_capacity(runes.len());
    // `starter` is out's last starter; `adjacent` says nothing stands
    // between it and the next character, otherwise `last_class` is the class
    // of the last character after it.
    let mut starter: Option<usize> = None;
    let mut adjacent = true;
    let mut last_class = 0u8;
    for (i, r) in runes.into_iter().enumerate() {
        let class = combining_class(r);
        if i == 0 {
            if class == 0 {
                starter = Some(0);
            }
            out.push(r);
            continue;
        }
        if let Some(s) = starter {
            if adjacent || last_class < class {
                if let Some(c) = out.get(s).and_then(|&a| compose_pair(a, r)) {
                    if let Some(slot) = out.get_mut(s) {
                        *slot = c;
                    }
                    continue;
                }
            }
        }
        if class == 0 {
            starter = Some(out.len());
            adjacent = true;
        } else {
            adjacent = false;
            last_class = class;
        }
        out.push(r);
    }
    out
}

fn compose_pair(a: u32, b: u32) -> Option<u32> {
    if (HANGUL_L..HANGUL_L + HANGUL_LN).contains(&a) && (HANGUL_V..HANGUL_V + HANGUL_VN).contains(&b) {
        return Some(HANGUL_S + ((a - HANGUL_L) * HANGUL_VN + (b - HANGUL_V)) * HANGUL_TN);
    }
    if (HANGUL_S..=HANGUL_S_LAST).contains(&a)
        && (a - HANGUL_S) % HANGUL_TN == 0
        && b > HANGUL_T
        && b < HANGUL_T + HANGUL_TN
    {
        return Some(a + (b - HANGUL_T));
    }
    let key = (a as u64) << 21 | b as u64;
    let i = COMPOSITION_KEYS.binary_search(&key).ok()?;
    COMPOSITION_RUNES.get(i).copied()
}

#[cfg(test)]
mod tests {
    use super::prepare;

    #[test]
    fn saslprep() {
        let cases = [
            ("pass\u{1}word ", "pass\u{1}word "),
            ("ｐａｓｓ", "pass"),
            ("cafe\u{301}", "café"),
            ("ﬁx", "fix"),
            ("a\u{a0}b", "a b"),
            ("pass\u{ad}word", "password"),
            ("a\u{200b}b", "a b"),
            ("I\u{ad}X", "IX"),
            ("a\u{305}\u{301}", "a\u{305}\u{301}"),
            ("a\u{323}\u{301}", "ạ\u{301}"),
            ("\u{1100}\u{1161}\u{11a8}", "각"),
            ("ｐass\u{80}word", "ｐass\u{80}word"),
            ("ｐass\u{e000}", "ｐass\u{e000}"),
            ("ｐass\u{1f600}", "ｐass\u{1f600}"),
            ("\u{5d0}ａ\u{5d1}", "\u{5d0}ａ\u{5d1}"),
            ("１\u{5d0}", "１\u{5d0}"),
            ("\u{5d0}１", "\u{5d0}１"),
            ("\u{5d0} \u{5d1}", "\u{5d0} \u{5d1}"),
            ("\u{5d0}１\u{5d1}", "\u{5d0}1\u{5d1}"),
            ("\u{ad}", "\u{ad}"),
        ];
        for (input, want) in cases {
            assert_eq!(prepare(input), want, "{input:?}");
        }
    }
}
