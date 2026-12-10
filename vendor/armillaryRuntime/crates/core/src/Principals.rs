//! Host credentials and their authority.
pub use ArmillaryKernel::Authority::*;
use crate::{Fault, Result};
const KEY_PREFIX: &str = "arm_sk_";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A new key: its public ID, the complete key shown once, and the verifier
/// the Store keeps.
pub struct IssuedKey {
    pub keyId: String,
    pub secret: String,
    pub verifier: String,
}

/// Generates a key from the system's secure random source.
pub fn issueKey() -> Result<IssuedKey> {
    use ring::rand::{SecureRandom, SystemRandom};
    let random = SystemRandom::new();
    let mut identifier = [0u8; 8];
    let mut secret = [0u8; 32];
    random
        .fill(&mut identifier)
        .and_then(|_| random.fill(&mut secret))
        .map_err(|_| Fault::new("auth.random", "Secure random source is unavailable"))?;
    let keyId = hex(&identifier);
    let secret = hex(&secret);
    Ok(IssuedKey {
        verifier: verifier(&keyId, &secret),
        secret: format!("{KEY_PREFIX}{keyId}_{secret}"),
        keyId,
    })
}

/// The key ID and secret of a key's text, or nothing for another format.
pub fn parseKey(text: &str) -> Option<(&str, &str)> {
    let (keyId, secret) = text.strip_prefix(KEY_PREFIX)?.split_once('_')?;
    let valid = |part: &str, length: std::ops::RangeInclusive<usize>| {
        length.contains(&part.len())
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    };
    (valid(keyId, 12..=32)
        && keyId.bytes().all(|byte| byte.is_ascii_alphanumeric())
        && valid(secret, 43..=128))
    .then_some((keyId, secret))
}

/// The domain-separated digest the Store keeps instead of a secret.
pub fn verifier(keyId: &str, secret: &str) -> String {
    crate::digest(format!("armillary-key-v1\0{keyId}\0{secret}").as_bytes())
}

/// Compares a secret with its stored verifier in constant time.
pub fn verify(stored: &str, keyId: &str, secret: &str) -> bool {
    use subtle::ConstantTimeEq;
    let presented = verifier(keyId, secret);
    stored.as_bytes().ct_eq(presented.as_bytes()).into()
}
