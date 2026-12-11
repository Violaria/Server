//! Password login. An account proves who may open a browser session for one
//! existing key; the key's access, expiry and revocation still decide what
//! the session may do. Accounts live in a private file beside the server
//! configuration and hold only salted PBKDF2-HMAC-SHA256 hashes.
use super::*;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{collections::HashMap, sync::Mutex};

const Scheme: &str = "pbkdf2-sha256";
/// Iterations of new hashes, as OWASP recommends for PBKDF2-HMAC-SHA256.
const DefaultIterations: u32 = 600_000;
/// The most iterations a stored hash may name, so a damaged file cannot stall a login.
const MostIterations: u32 = 10_000_000;
/// Compared when the account is unknown, so the reply takes as long as for a
/// known account. No password derives an all-zero output.
pub(crate) const UnknownAccountHash: &str = "pbkdf2-sha256$600000$00000000000000000000000000000000$0000000000000000000000000000000000000000000000000000000000000000";

fn Hex(Bytes: &[u8]) -> String {
    Bytes.iter().map(|Byte| format!("{Byte:02x}")).collect()
}
/// PBKDF2 (RFC 8018) with HMAC-SHA256 and one 32-byte block.
fn Derive(Password: &[u8], Salt: &[u8], Iterations: u32) -> [u8; 32] {
    let Prf = Hmac::<Sha256>::new_from_slice(Password).expect("HMAC accepts a key of any length");
    let mut Mac = Prf.clone();
    Mac.update(Salt);
    Mac.update(&1u32.to_be_bytes());
    let mut Block: [u8; 32] = Mac.finalize().into_bytes().into();
    let mut Output = Block;
    for _ in 1..Iterations {
        let mut Mac = Prf.clone();
        Mac.update(&Block);
        Block = Mac.finalize().into_bytes().into();
        for (Out, Byte) in Output.iter_mut().zip(Block) {
            *Out ^= Byte;
        }
    }
    Output
}
/// A new salted hash of `password`.
pub fn HashPassword(Password: &str) -> String {
    // A version 4 UUID carries 122 bits from the operating system generator.
    let Salt = Id().replace('-', "");
    format!(
        "{Scheme}${DefaultIterations}${Salt}${}",
        Hex(&Derive(
            Password.as_bytes(),
            Salt.as_bytes(),
            DefaultIterations
        ))
    )
}
/// Whether `password` matches `stored`, compared in constant time.
pub(crate) fn VerifyPassword(Password: &str, Stored: &str) -> bool {
    let mut Parts = Stored.split('$');
    let (Some(Scheme), Some(Iterations), Some(Salt), Some(Expected), None) = (
        Parts.next(),
        Parts.next(),
        Parts.next(),
        Parts.next(),
        Parts.next(),
    ) else {
        return false;
    };
    let Ok(Iterations) = Iterations.parse::<u32>() else {
        return false;
    };
    if !(1..=MostIterations).contains(&Iterations) {
        return false;
    }
    let Derived = Hex(&Derive(Password.as_bytes(), Salt.as_bytes(), Iterations));
    bool::from(Derived.as_bytes().ct_eq(Expected.as_bytes()))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Login {
    /// The key whose browser session the account opens.
    pub KeyId: String,
    pub Hash: String,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Logins {
    pub Accounts: BTreeMap<String, Login>,
}
/// The account file of a configuration: `logins.json` beside its browser session key.
pub fn LoginFile(Config: &Config) -> PathBuf {
    Config.BrowserKeyFile.parent().map_or_else(
        || PathBuf::from("logins.json"),
        |Dir| Dir.join("logins.json"),
    )
}
/// The accounts in `path`; no file means no accounts.
pub async fn ReadLogins(Path: &Path) -> Result<Logins> {
    let Place = || json!(Path.display().to_string());
    match tokio::fs::read(Path).await {
        Ok(Bytes) => serde_json::from_slice(&Bytes).map_err(|_| {
            Fault::New("Auth.File", "Login account file is not valid").Param("Path", Place())
        }),
        Err(Error) if Error.kind() == std::io::ErrorKind::NotFound => Ok(Logins::default()),
        Err(_) => {
            Err(Fault::New("Auth.File", "Could not read login account file").Param("Path", Place()))
        }
    }
}
pub fn WriteLogins(Path: &Path, Logins: &Logins) -> Result<()> {
    let mut Bytes = serde_json::to_vec_pretty(Logins)
        .map_err(|_| Fault::New("Auth.File", "Could not encode login accounts"))?;
    Bytes.push(b'\n');
    Session::WritePrivate(Path, &Bytes)
        .map_err(|_| Fault::New("Auth.File", "Could not write login account file"))
}
/// The check of an account name, matching the `PasswordLogin` schema.
pub fn ValidAccount(Account: &str) -> bool {
    (1..=64).contains(&Account.chars().count())
        && !Account.starts_with(char::is_whitespace)
        && !Account.chars().any(char::is_control)
}

/// Failures counted per account and for the whole Host.
const AccountFailures: u32 = 5;
const HostFailures: u32 = 20;
/// Seconds within which failures count together.
const Window: u64 = 15 * 60;
const FirstPause: u64 = 60;
const LongestPause: u64 = 15 * 60;
/// The entry of the whole Host; account names are never empty.
const HostEntry: &str = "";

#[derive(Clone, Copy)]
struct Strikes {
    WindowStart: u64,
    Failures: u32,
    BlockedUntil: u64,
    Pause: u64,
}
impl Strikes {
    fn Fresh(Now: u64) -> Self {
        Self {
            WindowStart: Now,
            Failures: 0,
            BlockedUntil: 0,
            Pause: FirstPause,
        }
    }
    fn Fail(&mut self, Limit: u32, Now: u64) {
        if Now >= self.WindowStart + Window {
            self.WindowStart = Now;
            self.Failures = 0;
        }
        // A quiet window after the last pause starts the pauses over.
        if self.BlockedUntil > 0 && Now >= self.BlockedUntil + Window {
            self.Pause = FirstPause;
        }
        self.Failures += 1;
        if self.Failures >= Limit {
            self.BlockedUntil = Now + self.Pause;
            self.Pause = (self.Pause * 2).min(LongestPause);
            self.Failures = 0;
            self.WindowStart = Now;
        }
    }
    fn Stale(&self, Now: u64) -> bool {
        Now >= self.WindowStart + Window && Now >= self.BlockedUntil + Window
    }
}

#[derive(Default)]
pub(crate) struct LoginThrottle {
    Entries: Mutex<HashMap<String, Strikes>>,
}
impl LoginThrottle {
    /// When password login for `account` opens again, if it is paused.
    pub(crate) fn Blocked(&self, Account: &str, Now: u64) -> Option<u64> {
        let Entries = self.Entries.lock().expect("Login throttle");
        [Account, HostEntry]
            .iter()
            .filter_map(|Name| Entries.get(*Name))
            .map(|Strikes| Strikes.BlockedUntil)
            .filter(|Until| *Until > Now)
            .max()
    }
    pub(crate) fn Failed(&self, Account: &str, Now: u64) {
        let mut Entries = self.Entries.lock().expect("Login throttle");
        Entries.retain(|_, Strikes| !Strikes.Stale(Now));
        for (Name, Limit) in [(Account, AccountFailures), (HostEntry, HostFailures)] {
            Entries
                .entry(Name.into())
                .or_insert_with(|| Strikes::Fresh(Now))
                .Fail(Limit, Now);
        }
    }
    pub(crate) fn Succeeded(&self, Account: &str) {
        self.Entries.lock().expect("Login throttle").remove(Account);
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn DerivationMatchesRfc7914Vectors() {
        assert_eq!(
            Hex(&Derive(b"passwd", b"salt", 1)),
            "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc"
        );
        assert_eq!(
            Hex(&Derive(b"Password", b"NaCl", 80_000)),
            "4ddcd8f60b98be21830cee5ef22701f9641a4418d04c0414aeff08876b34ab56"
        );
    }
    #[test]
    fn HashesVerifyOnlyTheirPassword() {
        let Stored = HashPassword("星月 ē correct horse");
        assert!(Stored.starts_with("pbkdf2-sha256$600000$"));
        assert!(VerifyPassword("星月 ē correct horse", &Stored));
        assert!(!VerifyPassword("星月 ē correct hors", &Stored));
        assert_ne!(Stored, HashPassword("星月 ē correct horse"));
        assert!(!VerifyPassword("", UnknownAccountHash));
        assert!(!VerifyPassword("x", "plain"));
        assert!(!VerifyPassword("x", "pbkdf2-sha256$0$aa$bb"));
        assert!(!VerifyPassword("x", "pbkdf2-sha256$99999999$aa$bb"));
    }
    #[test]
    fn AccountNamesFollowTheSchema() {
        assert!(ValidAccount("Nanako"));
        assert!(ValidAccount("星月 ē"));
        assert!(!ValidAccount(""));
        assert!(!ValidAccount(" Nanako"));
        assert!(!ValidAccount("a\nb"));
        assert!(!ValidAccount(&"a".repeat(65)));
    }
    #[test]
    fn FailuresPauseTheAccountThenTheHost() {
        let Throttle = LoginThrottle::default();
        let Now = 1_000_000;
        for _ in 0..4 {
            Throttle.Failed("Nanako", Now);
        }
        assert_eq!(Throttle.Blocked("Nanako", Now), None);
        Throttle.Failed("Nanako", Now);
        assert_eq!(Throttle.Blocked("Nanako", Now), Some(Now + 60));
        assert_eq!(Throttle.Blocked("other", Now), None);
        // The next pause of the same account is twice as long.
        for _ in 0..5 {
            Throttle.Failed("Nanako", Now + 60);
        }
        assert_eq!(Throttle.Blocked("Nanako", Now + 60), Some(Now + 180));
        Throttle.Succeeded("Nanako");
        assert_eq!(Throttle.Blocked("Nanako", Now + 60), None);
        // Twenty failures across accounts pause the whole Host.
        let Host = LoginThrottle::default();
        for Index in 0..20 {
            Host.Failed(&format!("guess{Index}"), Now);
        }
        assert_eq!(Host.Blocked("Nanako", Now), Some(Now + 60));
        assert_eq!(Host.Blocked("Nanako", Now + 60), None);
    }
    #[test]
    fn FailuresOutsideTheWindowDoNotAddUp() {
        let Throttle = LoginThrottle::default();
        let Now = 1_000_000;
        for Step in 0..8 {
            Throttle.Failed("Nanako", Now + Step * Window / 4);
        }
        assert_eq!(Throttle.Blocked("Nanako", Now + 2 * Window), None);
    }
}
