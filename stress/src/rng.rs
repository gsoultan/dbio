//! A small random generator (splitmix64): a run repeats from its seed.

#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number below `n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    /// A length: mostly short, now and then at or just past the size of a
    /// buffer or a packet.
    pub fn len(&mut self, max: usize) -> usize {
        let edge = [4096, 8192, 16_384, 32_768, 65_536, 1 << 20][self.below(6) as usize];
        let n = match self.below(10) {
            0 => 0,
            1..=5 => self.below(200) as usize,
            6 | 7 => self.below(10_000) as usize,
            8 => edge + self.below(80) as usize - 40,
            _ => self.below(300_000) as usize,
        };
        n.min(max)
    }
}

/// Text of `n` bytes that depends on `seed`, so a mixed-up or shifted value
/// never compares equal.
pub fn text(seed: u64, n: usize) -> String {
    let mut s = String::with_capacity(n + 16);
    let mut r = Rng::new(seed);
    while s.len() < n {
        let mut v = r.next();
        for _ in 0..12 {
            s.push((b'a' + (v % 26) as u8) as char);
            v /= 26;
        }
    }
    s.truncate(n);
    s
}
