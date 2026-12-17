//! Percent-decoding for connection URLs.

use std::borrow::Cow;

/// Decodes `%XX` escapes. A `%` not followed by two hex digits is an error,
/// never passed through, so a malformed password cannot silently become a
/// different one. With `plus_is_space`, as in a query string, `+` is a space.
#[allow(clippy::result_unit_err)]
pub fn percent_decode(s: &str, plus_is_space: bool) -> Result<Cow<'_, str>, ()> {
    if !s.bytes().any(|b| b == b'%' || (plus_is_space && b == b'+')) {
        return Ok(Cow::Borrowed(s));
    }
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while let Some(&c) = b.get(i) {
        match c {
            b'%' => {
                let (&h, &l) = (b.get(i + 1).ok_or(())?, b.get(i + 2).ok_or(())?);
                let hi = (h as char).to_digit(16).ok_or(())?;
                let lo = (l as char).to_digit(16).ok_or(())?;
                out.push((hi * 16 + lo) as u8);
                i += 3;
            }
            b'+' if plus_is_space => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map(Cow::Owned).map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn decodes() {
        assert_eq!(percent_decode("a%40b", false).unwrap(), "a@b");
        assert_eq!(percent_decode("a+b", true).unwrap(), "a b");
        assert_eq!(percent_decode("a+b", false).unwrap(), "a+b");
        assert!(percent_decode("a%4", false).is_err());
        assert!(percent_decode("a%zz", false).is_err());
    }
}
