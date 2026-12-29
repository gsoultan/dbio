//! Randomness from the operating system, for nonces and RSA padding.

/// Fills `buf` from the operating system's cryptographic random source.
#[cfg(unix)]
pub fn fill_random(buf: &mut [u8]) -> std::io::Result<()> {
    use std::io::Read;
    std::fs::File::open("/dev/urandom")?.read_exact(buf)
}

/// Fills `buf` from the operating system's cryptographic random source.
///
/// Windows has no random device file, and the call it does have needs
/// `unsafe`, which this crate forbids; `getrandom` makes that one call
/// (`ProcessPrng`/`BCryptGenRandom`) and is already in the tree for the
/// SQL Server and MongoDB encryption.
#[cfg(windows)]
pub fn fill_random(buf: &mut [u8]) -> std::io::Result<()> {
    getrandom::getrandom(buf).map_err(Into::into)
}

/// Fills `buf` from the operating system's cryptographic random source.
#[cfg(not(any(unix, windows)))]
pub fn fill_random(_: &mut [u8]) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "no operating-system random source is wired up on this platform",
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    fn fills() {
        let (mut a, mut b) = ([0u8; 32], [0u8; 32]);
        super::fill_random(&mut a).unwrap();
        super::fill_random(&mut b).unwrap();
        assert_ne!(a, b);
    }
}
