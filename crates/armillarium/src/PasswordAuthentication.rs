//! Password login. An account proves who may open a browser session for one
//! existing key; the key's access, expiry and revocation still decide what
//! the session may do. Accounts live in a private file beside the server
//! configuration and hold only salted PBKDF2-HMAC-SHA256 hashes.
use super::*;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{collections::HashMap, sync::Mutex};

const SCHEME: &str = "pbkdf2-sha256";
/// Iterations of new hashes, as OWASP recommends for PBKDF2-HMAC-SHA256.
const ITERATIONS: u32 = 600_000;
/// The most iterations a stored hash may name, so a damaged file cannot stall a login.
const MOST_ITERATIONS: u32 = 10_000_000;
/// Compared when the account is unknown, so the reply takes as long as for a
/// known account. No password derives an all-zero output.
pub(crate) const UNKNOWN_ACCOUNT_HASH: &str = "pbkdf2-sha256$600000$00000000000000000000000000000000$0000000000000000000000000000000000000000000000000000000000000000";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
/// PBKDF2 (RFC 8018) with HMAC-SHA256 and one 32-byte block.
fn derive(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let prf = Hmac::<Sha256>::new_from_slice(password).expect("HMAC accepts a key of any length");
    let mut mac = prf.clone();
    mac.update(salt);
    mac.update(&1u32.to_be_bytes());
    let mut block: [u8; 32] = mac.finalize().into_bytes().into();
    let mut output = block;
    for _ in 1..iterations {
        let mut mac = prf.clone();
        mac.update(&block);
        block = mac.finalize().into_bytes().into();
        for (out, byte) in output.iter_mut().zip(block) {
            *out ^= byte;
        }
    }
    output
}
/// A new salted hash of `password`.
pub fn hashPassword(password: &str) -> String {
    // A version 4 UUID carries 122 bits from the operating system generator.
    let salt = id().replace('-', "");
    format!(
        "{SCHEME}${ITERATIONS}${salt}${}",
        hex(&derive(password.as_bytes(), salt.as_bytes(), ITERATIONS))
    )
}
/// Whether `password` matches `stored`, compared in constant time.
pub(crate) fn verifyPassword(password: &str, stored: &str) -> bool {
    let mut parts = stored.split('$');
    let (Some(SCHEME), Some(iterations), Some(salt), Some(expected), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    let Ok(iterations) = iterations.parse::<u32>() else {
        return false;
    };
    if !(1..=MOST_ITERATIONS).contains(&iterations) {
        return false;
    }
    let derived = hex(&derive(password.as_bytes(), salt.as_bytes(), iterations));
    bool::from(derived.as_bytes().ct_eq(expected.as_bytes()))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Login {
    /// The key whose browser session the account opens.
    pub keyId: String,
    pub hash: String,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Logins {
    pub accounts: BTreeMap<String, Login>,
}
/// The account file of a configuration: `logins.json` beside its browser session key.
pub fn loginFile(config: &Config) -> PathBuf {
    config.browserKeyFile.parent().map_or_else(
        || PathBuf::from("logins.json"),
        |dir| dir.join("logins.json"),
    )
}
/// The accounts in `path`; no file means no accounts.
pub async fn readLogins(path: &Path) -> Result<Logins> {
    let place = || json!(path.display().to_string());
    match tokio::fs::read(path).await {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| {
            Fault::new("auth.file", "Login account file is not valid").param("path", place())
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Logins::default()),
        Err(_) => {
            Err(Fault::new("auth.file", "Could not read login account file").param("path", place()))
        }
    }
}
pub fn writeLogins(path: &Path, logins: &Logins) -> Result<()> {
    let mut bytes = serde_json::to_vec_pretty(logins)
        .map_err(|_| Fault::new("auth.file", "Could not encode login accounts"))?;
    bytes.push(b'\n');
    Session::writePrivate(path, &bytes)
        .map_err(|_| Fault::new("auth.file", "Could not write login account file"))
}
/// The check of an account name, matching the `PasswordLogin` schema.
pub fn validAccount(account: &str) -> bool {
    (1..=64).contains(&account.chars().count())
        && !account.starts_with(char::is_whitespace)
        && !account.chars().any(char::is_control)
}

/// Failures counted per account and for the whole Host.
const ACCOUNT_FAILURES: u32 = 5;
const HOST_FAILURES: u32 = 20;
/// Seconds within which failures count together.
const WINDOW: u64 = 15 * 60;
const FIRST_PAUSE: u64 = 60;
const LONGEST_PAUSE: u64 = 15 * 60;
/// The entry of the whole Host; account names are never empty.
const HOST: &str = "";

#[derive(Clone, Copy)]
struct Strikes {
    windowStart: u64,
    failures: u32,
    blockedUntil: u64,
    pause: u64,
}
impl Strikes {
    fn fresh(now: u64) -> Self {
        Self {
            windowStart: now,
            failures: 0,
            blockedUntil: 0,
            pause: FIRST_PAUSE,
        }
    }
    fn fail(&mut self, limit: u32, now: u64) {
        if now >= self.windowStart + WINDOW {
            self.windowStart = now;
            self.failures = 0;
        }
        // A quiet window after the last pause starts the pauses over.
        if self.blockedUntil > 0 && now >= self.blockedUntil + WINDOW {
            self.pause = FIRST_PAUSE;
        }
        self.failures += 1;
        if self.failures >= limit {
            self.blockedUntil = now + self.pause;
            self.pause = (self.pause * 2).min(LONGEST_PAUSE);
            self.failures = 0;
            self.windowStart = now;
        }
    }
    fn stale(&self, now: u64) -> bool {
        now >= self.windowStart + WINDOW && now >= self.blockedUntil + WINDOW
    }
}

#[derive(Default)]
pub(crate) struct LoginThrottle {
    entries: Mutex<HashMap<String, Strikes>>,
}
impl LoginThrottle {
    /// When password login for `account` opens again, if it is paused.
    pub(crate) fn blocked(&self, account: &str, now: u64) -> Option<u64> {
        let entries = self.entries.lock().expect("Login throttle");
        [account, HOST]
            .iter()
            .filter_map(|name| entries.get(*name))
            .map(|strikes| strikes.blockedUntil)
            .filter(|until| *until > now)
            .max()
    }
    pub(crate) fn failed(&self, account: &str, now: u64) {
        let mut entries = self.entries.lock().expect("Login throttle");
        entries.retain(|_, strikes| !strikes.stale(now));
        for (name, limit) in [(account, ACCOUNT_FAILURES), (HOST, HOST_FAILURES)] {
            entries
                .entry(name.into())
                .or_insert_with(|| Strikes::fresh(now))
                .fail(limit, now);
        }
    }
    pub(crate) fn succeeded(&self, account: &str) {
        self.entries.lock().expect("Login throttle").remove(account);
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn derivationMatchesRfc7914Vectors() {
        assert_eq!(
            hex(&derive(b"passwd", b"salt", 1)),
            "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc"
        );
        assert_eq!(
            hex(&derive(b"Password", b"NaCl", 80_000)),
            "4ddcd8f60b98be21830cee5ef22701f9641a4418d04c0414aeff08876b34ab56"
        );
    }
    #[test]
    fn hashesVerifyOnlyTheirPassword() {
        let stored = hashPassword("星月 ē correct horse");
        assert!(stored.starts_with("pbkdf2-sha256$600000$"));
        assert!(verifyPassword("星月 ē correct horse", &stored));
        assert!(!verifyPassword("星月 ē correct hors", &stored));
        assert_ne!(stored, hashPassword("星月 ē correct horse"));
        assert!(!verifyPassword("", UNKNOWN_ACCOUNT_HASH));
        assert!(!verifyPassword("x", "plain"));
        assert!(!verifyPassword("x", "pbkdf2-sha256$0$aa$bb"));
        assert!(!verifyPassword("x", "pbkdf2-sha256$99999999$aa$bb"));
    }
    #[test]
    fn accountNamesFollowTheSchema() {
        assert!(validAccount("Nanako"));
        assert!(validAccount("星月 ē"));
        assert!(!validAccount(""));
        assert!(!validAccount(" Nanako"));
        assert!(!validAccount("a\nb"));
        assert!(!validAccount(&"a".repeat(65)));
    }
    #[test]
    fn failuresPauseTheAccountThenTheHost() {
        let throttle = LoginThrottle::default();
        let now = 1_000_000;
        for _ in 0..4 {
            throttle.failed("Nanako", now);
        }
        assert_eq!(throttle.blocked("Nanako", now), None);
        throttle.failed("Nanako", now);
        assert_eq!(throttle.blocked("Nanako", now), Some(now + 60));
        assert_eq!(throttle.blocked("other", now), None);
        // The next pause of the same account is twice as long.
        for _ in 0..5 {
            throttle.failed("Nanako", now + 60);
        }
        assert_eq!(throttle.blocked("Nanako", now + 60), Some(now + 180));
        throttle.succeeded("Nanako");
        assert_eq!(throttle.blocked("Nanako", now + 60), None);
        // Twenty failures across accounts pause the whole Host.
        let host = LoginThrottle::default();
        for index in 0..20 {
            host.failed(&format!("guess{index}"), now);
        }
        assert_eq!(host.blocked("Nanako", now), Some(now + 60));
        assert_eq!(host.blocked("Nanako", now + 60), None);
    }
    #[test]
    fn failuresOutsideTheWindowDoNotAddUp() {
        let throttle = LoginThrottle::default();
        let now = 1_000_000;
        for step in 0..8 {
            throttle.failed("Nanako", now + step * WINDOW / 4);
        }
        assert_eq!(throttle.blocked("Nanako", now + 2 * WINDOW), None);
    }
}
