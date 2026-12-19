//! AWS Signature Version 4 on the WebSocket upgrade: Amazon Neptune's IAM
//! authentication.

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

/// The keys an upgrade is signed with, and where they are used.
#[derive(Clone)]
pub(crate) struct Aws {
    pub(crate) region: String,
    pub(crate) service: String,
    /// The keys, or `None` to read them from the environment at each
    /// connect (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
    /// `AWS_SESSION_TOKEN`), so keys that rotate are picked up.
    pub(crate) keys: Option<Keys>,
}

#[derive(Clone)]
pub(crate) struct Keys {
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) session_token: Option<String>,
}

impl std::fmt::Debug for Aws {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The keys are never printed.
        f.debug_struct("Aws").field("region", &self.region).field("service", &self.service).finish_non_exhaustive()
    }
}

impl Keys {
    pub(crate) fn from_env() -> Option<Keys> {
        let get = |k| std::env::var(k).ok().filter(|v: &String| !v.is_empty());
        Some(Keys {
            access_key_id: get("AWS_ACCESS_KEY_ID")?,
            secret_access_key: get("AWS_SECRET_ACCESS_KEY")?,
            session_token: get("AWS_SESSION_TOKEN"),
        })
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

fn hex(out: &mut String, bytes: &[u8]) {
    for b in bytes {
        out.push(HEX.get(usize::from(b >> 4)).copied().map_or('0', char::from));
        out.push(HEX.get(usize::from(b & 15)).copied().map_or('0', char::from));
    }
}

fn mac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let Ok(mut m) = <HmacSha256 as KeyInit>::new_from_slice(key) else { return [0; 32] };
    m.update(data);
    m.finalize().into_bytes().into()
}

/// `YYYYMMDDTHHMMSSZ` for a time.
pub(crate) fn amz_date(t: SystemTime) -> String {
    let secs = t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Days to a civil date (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z", rem / 3600, rem % 3600 / 60, rem % 60)
}

/// Percent-encodes all but the unreserved characters (and `/` when
/// `slash`), as SigV4 asks.
fn uri_encode(out: &mut String, s: &str, slash: bool) {
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') || (slash && b == b'/') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(HEX.get(usize::from(b >> 4)).map_or('0', |&c| char::from(c).to_ascii_uppercase()));
            out.push(HEX.get(usize::from(b & 15)).map_or('0', |&c| char::from(c).to_ascii_uppercase()));
        }
    }
}

/// The headers that sign `GET path` to `host` (the Host header's value,
/// with its port when it has one): `X-Amz-Date`, `X-Amz-Security-Token`
/// with temporary keys, and `Authorization`.
pub(crate) fn sign(aws: &Aws, keys: &Keys, host: &str, path: &str, now: SystemTime) -> Vec<(String, String)> {
    let date = amz_date(now);
    let day = date.get(..8).unwrap_or_default();
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let path = if path.is_empty() { "/" } else { path };
    // The canonical request. Services other than S3 encode the path twice.
    let mut once = String::new();
    uri_encode(&mut once, path, true);
    let mut creq = String::with_capacity(256);
    creq.push_str("GET\n");
    uri_encode(&mut creq, &once, true);
    creq.push('\n');
    let mut params: Vec<(&str, &str)> =
        query.split('&').filter(|p| !p.is_empty()).map(|p| p.split_once('=').unwrap_or((p, ""))).collect();
    params.sort_unstable();
    for (i, (k, v)) in params.iter().enumerate() {
        if i > 0 {
            creq.push('&');
        }
        uri_encode(&mut creq, k, false);
        creq.push('=');
        uri_encode(&mut creq, v, false);
    }
    creq.push_str("\nhost:");
    creq.push_str(host.trim());
    creq.push_str("\nx-amz-date:");
    creq.push_str(&date);
    let mut signed = "host;x-amz-date";
    if let Some(t) = &keys.session_token {
        creq.push_str("\nx-amz-security-token:");
        creq.push_str(t.trim());
        signed = "host;x-amz-date;x-amz-security-token";
    }
    creq.push_str("\n\n");
    creq.push_str(signed);
    creq.push('\n');
    // The empty body's hash.
    hex(&mut creq, &Sha256::digest(b""));
    // The string to sign.
    let scope = format!("{day}/{}/{}/aws4_request", aws.region, aws.service);
    let mut sts = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n");
    hex(&mut sts, &Sha256::digest(creq.as_bytes()));
    // The key, derived for the day, the region and the service.
    let k = mac(format!("AWS4{}", keys.secret_access_key).as_bytes(), day.as_bytes());
    let k = mac(&k, aws.region.as_bytes());
    let k = mac(&k, aws.service.as_bytes());
    let k = mac(&k, b"aws4_request");
    let mut auth =
        format!("AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature=", keys.access_key_id);
    hex(&mut auth, &mac(&k, sts.as_bytes()));
    let mut out = vec![("X-Amz-Date".to_owned(), date.clone())];
    if let Some(t) = &keys.session_token {
        out.push(("X-Amz-Security-Token".to_owned(), t.clone()));
    }
    out.push(("Authorization".to_owned(), auth));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn keys(token: Option<&str>) -> Keys {
        Keys {
            access_key_id: "AKIDEXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
            session_token: token.map(Into::into),
        }
    }

    #[test]
    fn dates() {
        assert_eq!(amz_date(UNIX_EPOCH), "19700101T000000Z");
        assert_eq!(amz_date(UNIX_EPOCH + Duration::from_secs(1_440_938_160)), "20150830T123600Z");
        assert_eq!(amz_date(UNIX_EPOCH + Duration::from_secs(951_782_400)), "20000229T000000Z");
    }

    /// AWS's own test suite: get-vanilla, get-vanilla-query-order-key-case
    /// and post-sts-token's header form (as a GET).
    #[test]
    fn aws_test_vectors() {
        let aws = Aws { region: "us-east-1".into(), service: "service".into(), keys: None };
        let now = UNIX_EPOCH + Duration::from_secs(1_440_938_160);
        let h = sign(&aws, &keys(None), "example.amazonaws.com", "/", now);
        assert_eq!(h[0], ("X-Amz-Date".into(), "20150830T123600Z".into()));
        assert_eq!(
            h[1].1,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
        let h = sign(&aws, &keys(None), "example.amazonaws.com", "/?Param2=value2&Param1=value1", now);
        assert!(h[1].1.ends_with("Signature=b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500"));
    }

    #[test]
    fn temporary_keys_sign_the_token() {
        let aws = Aws { region: "us-east-1".into(), service: "neptune-db".into(), keys: None };
        let now = UNIX_EPOCH + Duration::from_secs(1_440_938_160);
        let h = sign(&aws, &keys(Some("tok")), "db.example:8182", "/gremlin", now);
        assert_eq!(h.len(), 3);
        assert_eq!(h[1], ("X-Amz-Security-Token".into(), "tok".into()));
        assert!(h[2].1.contains("SignedHeaders=host;x-amz-date;x-amz-security-token, Signature="));
        assert!(format!("{aws:?}").contains("neptune-db"));
    }
}
