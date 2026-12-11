//! Host credentials and their authority.
use crate::{Fault, Result};
pub use ArmillaryKernel::Authority::*;
const KeyPrefix: &str = "arm_sk_";

fn Hex(Bytes: &[u8]) -> String {
    Bytes.iter().map(|Byte| format!("{Byte:02x}")).collect()
}

/// A new key: its public ID, the complete key shown once, and the verifier
/// the Store keeps.
pub struct IssuedKey {
    pub KeyId: String,
    pub Secret: String,
    pub Verifier: String,
}

/// Generates a key from the system's secure random source.
pub fn IssueKey() -> Result<IssuedKey> {
    use ring::rand::{SecureRandom, SystemRandom};
    let Random = SystemRandom::new();
    let mut Identifier = [0u8; 8];
    let mut Secret = [0u8; 32];
    Random
        .fill(&mut Identifier)
        .and_then(|_| Random.fill(&mut Secret))
        .map_err(|_| Fault::New("Auth.Random", "Secure random source is unavailable"))?;
    let KeyId = Hex(&Identifier);
    let Secret = Hex(&Secret);
    Ok(IssuedKey {
        Verifier: Verifier(&KeyId, &Secret),
        Secret: format!("{KeyPrefix}{KeyId}_{Secret}"),
        KeyId,
    })
}

/// The key ID and secret of a key's text, or nothing for another format.
pub fn ParseKey(Text: &str) -> Option<(&str, &str)> {
    let (KeyId, Secret) = Text.strip_prefix(KeyPrefix)?.split_once('_')?;
    let Valid = |Part: &str, Length: std::ops::RangeInclusive<usize>| {
        Length.contains(&Part.len())
            && Part
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || Byte == b'_' || Byte == b'-')
    };
    (Valid(KeyId, 12..=32)
        && KeyId.bytes().all(|Byte| Byte.is_ascii_alphanumeric())
        && Valid(Secret, 43..=128))
    .then_some((KeyId, Secret))
}

/// The domain-separated digest the Store keeps instead of a secret.
pub fn Verifier(KeyId: &str, Secret: &str) -> String {
    crate::Digest(format!("armillary-key-v1\0{KeyId}\0{Secret}").as_bytes())
}

/// Compares a secret with its stored verifier in constant time.
pub fn Verify(Stored: &str, KeyId: &str, Secret: &str) -> bool {
    use subtle::ConstantTimeEq;
    let Presented = Verifier(KeyId, Secret);
    Stored.as_bytes().ct_eq(Presented.as_bytes()).into()
}
