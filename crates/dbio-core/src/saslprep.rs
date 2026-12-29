//! SASLprep (RFC 4013) of a password, as PostgreSQL's `pg_saslprep` and
//! MongoDB's SCRAM-SHA-256 do it, so that what the client hashes is what
//! the server hashed when the password was set.

mod tables;

use std::borrow::Cow;
use tables::*;

/// Prepares a password for SCRAM: RFC 4013's SASLprep, with PostgreSQL's
/// two exceptions. A password of ASCII alone is used as it is without being
/// looked at; one that SASLprep prohibits, or maps to nothing at all, is
/// used as it is too.
///
/// SASLprep maps non-ASCII spaces to a space and removes the characters
/// commonly mapped to nothing, such as a soft hyphen; normalizes to NFKC,
/// which turns a full-width A into A and composes an e and a combining acute
/// into é; then prohibits control and private-use characters, code points
/// unassigned in Unicode 3.2, and right-to-left text mixed with
/// left-to-right.
pub fn prepare(password: &str) -> Cow<'_, str> {
    if password.is_ascii() {
        return Cow::Borrowed(password);
    }
    let mut mapped: Vec<char> = Vec::with_capacity(password.len());
    for c in password.chars() {
        if in_ranges(SPACE, c) {
            mapped.push(' ');
        } else if !in_ranges(NOTHING, c) {
            mapped.push(c);
        }
    }
    let prepared = nfkc(&mapped);
    if prepared.is_empty() || prepared.iter().any(|&c| in_ranges(PROHIBITED, c)) || !bidi_allowed(&prepared) {
        return Cow::Borrowed(password);
    }
    Cow::Owned(prepared.into_iter().collect())
}

fn in_ranges(ranges: &[(u32, u32)], c: char) -> bool {
    let c = c as u32;
    let i = ranges.partition_point(|&(_, hi)| hi < c);
    ranges.get(i).is_some_and(|&(lo, _)| lo <= c)
}

/// RFC 3454's section 6: a string with right-to-left characters has no
/// left-to-right ones, and begins and ends with a right-to-left one.
fn bidi_allowed(s: &[char]) -> bool {
    if !s.iter().any(|&c| in_ranges(RAND_AL, c)) {
        return true;
    }
    !s.iter().any(|&c| in_ranges(L, c))
        && s.first().is_some_and(|&c| in_ranges(RAND_AL, c))
        && s.last().is_some_and(|&c| in_ranges(RAND_AL, c))
}

// The Hangul syllables decompose and compose by arithmetic, as the Unicode
// standard defines in section 3.12.
const S_BASE: u32 = 0xAC00;
const L_BASE: u32 = 0x1100;
const V_BASE: u32 = 0x1161;
const T_BASE: u32 = 0x11A7;
const L_COUNT: u32 = 19;
const V_COUNT: u32 = 21;
const T_COUNT: u32 = 28;
const N_COUNT: u32 = V_COUNT * T_COUNT;
const S_COUNT: u32 = L_COUNT * N_COUNT;

fn ch(v: u32) -> char {
    char::from_u32(v).unwrap_or('\u{FFFD}')
}

/// Normalization Form KC: the full compatibility decomposition, put in
/// canonical order, then canonically composed.
pub(crate) fn nfkc(s: &[char]) -> Vec<char> {
    let mut d = Vec::with_capacity(s.len());
    for &c in s {
        decompose(c, &mut d);
    }
    canonical_order(&mut d);
    compose(d)
}

fn decompose(c: char, out: &mut Vec<char>) {
    let v = c as u32;
    if (S_BASE..S_BASE + S_COUNT).contains(&v) {
        let i = v - S_BASE;
        out.push(ch(L_BASE + i / N_COUNT));
        out.push(ch(V_BASE + i % N_COUNT / T_COUNT));
        if !i.is_multiple_of(T_COUNT) {
            out.push(ch(T_BASE + i % T_COUNT));
        }
        return;
    }
    let Ok(i) = NFKD_RUNES.binary_search(&v) else {
        out.push(c);
        return;
    };
    let span = NFKD_OFFSETS.get(i).zip(NFKD_OFFSETS.get(i + 1));
    match span.and_then(|(&a, &b)| NFKD_DATA.get(usize::from(a)..usize::from(b))) {
        Some(d) => out.extend(d.iter().map(|&v| ch(v))),
        None => out.push(c),
    }
}

fn class(c: char) -> u8 {
    let c = c as u32;
    let i = COMBINING.partition_point(|&(_, hi, _)| hi < c);
    match COMBINING.get(i) {
        Some(&(lo, _, k)) if lo <= c => k,
        _ => 0,
    }
}

/// Sorts each run of combining marks by class, keeping the order of marks
/// of one class.
fn canonical_order(s: &mut [char]) {
    let mut start = 0;
    while start < s.len() {
        if s.get(start).is_none_or(|&c| class(c) == 0) {
            start += 1;
            continue;
        }
        let mut end = start;
        while s.get(end).is_some_and(|&c| class(c) != 0) {
            end += 1;
        }
        if let Some(run) = s.get_mut(start..end) {
            run.sort_by_key(|&c| class(c));
        }
        start = end;
    }
}

/// Canonical composition: each character joined to the last starter before
/// it, unless something between them blocks it, which a starter or a mark
/// of the same or a higher class does. Two adjacent starters may join, as a
/// Hangul LV syllable and a trailing consonant do.
fn compose(s: Vec<char>) -> Vec<char> {
    let mut out: Vec<char> = Vec::with_capacity(s.len());
    let mut it = s.into_iter();
    let Some(first) = it.next() else { return out };
    out.push(first);
    // The last starter's place, if any; whether nothing stands between it
    // and the next character, else the class of the last one after it.
    let mut starter = (class(first) == 0).then_some(0usize);
    let (mut adjacent, mut last_class) = (true, 0u8);
    for c in it {
        let k = class(c);
        if let Some(si) = starter {
            if adjacent || last_class < k {
                if let Some(slot) = out.get_mut(si) {
                    if let Some(joined) = compose_pair(*slot, c) {
                        *slot = joined;
                        continue;
                    }
                }
            }
        }
        if k == 0 {
            starter = Some(out.len());
            adjacent = true;
        } else {
            adjacent = false;
            last_class = k;
        }
        out.push(c);
    }
    out
}

fn compose_pair(a: char, b: char) -> Option<char> {
    let (a, b) = (a as u32, b as u32);
    if (L_BASE..L_BASE + L_COUNT).contains(&a) && (V_BASE..V_BASE + V_COUNT).contains(&b) {
        return char::from_u32(S_BASE + ((a - L_BASE) * V_COUNT + (b - V_BASE)) * T_COUNT);
    }
    if (S_BASE..S_BASE + S_COUNT).contains(&a)
        && (a - S_BASE).is_multiple_of(T_COUNT)
        && b > T_BASE
        && b < T_BASE + T_COUNT
    {
        return char::from_u32(a + (b - T_BASE));
    }
    let key = u64::from(a) << 21 | u64::from(b);
    let i = COMPOSITION_KEYS.binary_search(&key).ok()?;
    COMPOSITION_RUNES.get(i).and_then(|&v| char::from_u32(v))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saslprep_as_postgres_does() {
        for (name, input, want) in [
            ("ASCII is untouched, controls and all", "pass\x01word ", "pass\x01word "),
            ("full-width letters are normalized", "ｐａｓｓ", "pass"),
            ("a decomposed accent is composed", "cafe\u{301}", "café"),
            ("a ligature is decomposed", "ﬁx", "fix"),
            ("a no-break space is a space", "a\u{a0}b", "a b"),
            ("a soft hyphen is removed", "pass\u{ad}word", "password"),
            ("a zero-width space is a space, which wins over nothing", "a\u{200b}b", "a b"),
            ("RFC 4013's example", "I\u{ad}X", "IX"),
            ("a mark blocked by one of its class does not compose", "a\u{305}\u{301}", "a\u{305}\u{301}"),
            ("a mark past one of a lower class composes", "a\u{323}\u{301}", "ạ́"),
            ("Hangul composes", "\u{1100}\u{1161}\u{11a8}", "각"),
            ("a control character prohibits", "ｐass\u{80}word", "ｐass\u{80}word"),
            ("private use prohibits", "ｐass\u{e000}", "ｐass\u{e000}"),
            ("unassigned in Unicode 3.2 prohibits", "ｐass\u{1f600}", "ｐass\u{1f600}"),
            ("right-to-left mixed with left-to-right prohibits", "אａב", "אａב"),
            ("right-to-left that does not begin with it prohibits", "１א", "１א"),
            ("right-to-left that does not end with it prohibits", "א１", "א１"),
            ("right-to-left alone is allowed", "א ב", "א ב"),
            ("neutral digits inside right-to-left are allowed", "א１ב", "א1ב"),
            ("mapped to nothing at all is used as it is", "\u{ad}", "\u{ad}"),
        ] {
            assert_eq!(prepare(input), want, "{name}");
        }
    }

    /// The normalization agrees with x/text's NFKC on every code point it
    /// changes and on thousands of strings: caduceus's vectors.
    #[test]
    fn nfkc_vectors() {
        let text = include_str!("../tests/data/nfkc_vectors.txt");
        let mut n = 0;
        for line in text.lines().filter(|l| !l.is_empty()) {
            let (input, want) = vector(line);
            let got: String = nfkc(&input.chars().collect::<Vec<_>>()).into_iter().collect();
            assert_eq!(got, want, "{input:?}");
            n += 1;
        }
        assert!(n > 5000, "{n} vectors");
    }

    /// A line of two Go-quoted strings.
    fn vector(line: &str) -> (String, String) {
        let (a, rest) = unquote(line);
        let (b, _) = unquote(rest.trim_start());
        (a, b)
    }

    fn unquote(s: &str) -> (String, &str) {
        let mut out = String::new();
        let mut it = s.strip_prefix('"').unwrap().char_indices();
        let body = s.strip_prefix('"').unwrap();
        while let Some((i, c)) = it.next() {
            match c {
                '"' => return (out, &body[i + 1..]),
                '\\' => {
                    let (_, e) = it.next().unwrap();
                    let hex = |it: &mut std::str::CharIndices<'_>, n: usize| {
                        let h: String = (0..n).map(|_| it.next().unwrap().1).collect();
                        u32::from_str_radix(&h, 16).unwrap()
                    };
                    match e {
                        'u' => out.push(char::from_u32(hex(&mut it, 4)).unwrap()),
                        'U' => out.push(char::from_u32(hex(&mut it, 8)).unwrap()),
                        'x' => out.push(char::from_u32(hex(&mut it, 2)).unwrap()),
                        'n' => out.push('\n'),
                        't' => out.push('\t'),
                        'r' => out.push('\r'),
                        'a' => out.push('\x07'),
                        'b' => out.push('\x08'),
                        'f' => out.push('\x0c'),
                        'v' => out.push('\x0b'),
                        '\\' => out.push('\\'),
                        '"' => out.push('"'),
                        '\'' => out.push('\''),
                        other => panic!("escape {other}"),
                    }
                }
                c => out.push(c),
            }
        }
        panic!("unterminated {s}");
    }
}
