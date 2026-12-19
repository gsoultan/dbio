//! The waits between retries of a transaction.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The wait before the first retry.
pub(crate) const FIRST_DELAY: Duration = Duration::from_secs(1);
/// The longest wait.
pub(crate) const MAX_DELAY: Duration = Duration::from_secs(8);

/// A seed for [`jitter`], different from call to call.
pub(crate) fn seed(start: Instant) -> u64 {
    static CALLS: AtomicU64 = AtomicU64::new(0);
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let n = CALLS.fetch_add(1, Ordering::Relaxed);
    t.as_nanos() as u64 ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ start.elapsed().as_nanos() as u64
}

/// `d`, made 20% shorter or longer at random, so clients that failed
/// together do not retry together.
pub(crate) fn jitter(d: Duration, seed: &mut u64) -> Duration {
    // splitmix64
    *seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *seed;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    // A factor in [0.8, 1.2).
    let f = 0.8 + (z >> 11) as f64 / (1u64 << 53) as f64 * 0.4;
    d.mul_f64(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_stays_in_bounds() {
        let mut s = seed(Instant::now());
        for _ in 0..1000 {
            let d = jitter(Duration::from_secs(1), &mut s);
            assert!(d >= Duration::from_millis(800) && d < Duration::from_millis(1200), "{d:?}");
        }
    }
}
