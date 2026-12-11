//! Browser sessions. The cookie carries a random identifier that names an
//! expiring entry bound to the key that opened it, directly or through a
//! password login; a key only ever arrives in the Authorization header. The
//! table keeps identifier digests only and survives restarts in the data
//! directory.
use super::*;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) const BrowserSessionCookie: &str = "armillarium_session";
/// Lifetime of a session opened without asking to stay signed in.
pub(crate) const BrowserSessionLifetime: Duration = Duration::from_secs(12 * 60 * 60);
/// Lifetime of a session whose password login asked to stay signed in,
/// counted from its last use: the longest cookie browsers keep.
pub(crate) const RememberedSessionLifetime: Duration = Duration::from_secs(400 * 24 * 60 * 60);
/// A remembered session in use is renewed at most this often.
const RenewalInterval: u64 = 24 * 60 * 60;

/// Seconds since the epoch; a clock before the epoch reads as the epoch.
pub(crate) fn WallSeconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |Elapsed| Elapsed.as_secs())
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    KeyId: String,
    /// Seconds since the epoch.
    ExpiresAt: u64,
    /// Each use renews the session for another `RememberedSessionLifetime`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    Remember: bool,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Table {
    /// Keyed by the identifier digest, so the file reveals no identifier.
    Sessions: HashMap<String, Entry>,
}

pub(crate) struct BrowserSessions {
    Key: String,
    /// Where the table is kept; a table without a file lives in memory only.
    File: Option<PathBuf>,
    Entries: Mutex<HashMap<String, Entry>>,
}
impl BrowserSessions {
    /// A table kept in memory only.
    #[cfg(test)]
    pub(crate) fn New(Key: String) -> Self {
        Self {
            Key,
            File: None,
            Entries: Mutex::new(HashMap::new()),
        }
    }
    /// The table kept in `file`, with the sessions that have not expired.
    pub(crate) async fn Load(Key: String, File: PathBuf) -> Result<Self> {
        let mut Entries = match tokio::fs::read(&File).await {
            Ok(Bytes) => {
                serde_json::from_slice::<Table>(&Bytes)
                    .map_err(|_| {
                        Fault::New("Auth.File", "Browser session table is not valid")
                            .Param("Path", json!(File.display().to_string()))
                    })?
                    .Sessions
            }
            Err(Error) if Error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(_) => {
                return Err(
                    Fault::New("Auth.File", "Could not read browser session table")
                        .Param("Path", json!(File.display().to_string())),
                );
            }
        };
        let Now = WallSeconds();
        Entries.retain(|_, Entry| Entry.ExpiresAt > Now);
        Ok(Self {
            Key,
            File: Some(File),
            Entries: Mutex::new(Entries),
        })
    }
    /// Opens a session bound to `keyId` for `lifetime`; a remembered session
    /// lasts `RememberedSessionLifetime` from its last use instead.
    pub(crate) fn Open(&self, KeyId: &str, Lifetime: Duration, Remember: bool) -> Result<String> {
        self.OpenAt(KeyId, Lifetime, Remember, WallSeconds())
    }
    /// Extends a remembered session in use; true when its cookie should be
    /// sent again with the new lifetime.
    pub(crate) fn Renew(&self, Identifier: &str) -> bool {
        self.RenewAt(Identifier, WallSeconds())
    }
    fn RenewAt(&self, Identifier: &str, Now: u64) -> bool {
        let Lifetime = RememberedSessionLifetime.as_secs();
        let mut Entries = self.Entries.lock().expect("Browser session table");
        let Some(Entry) = Entries.get_mut(&Digest(Identifier.as_bytes())) else {
            return false;
        };
        if !Entry.Remember
            || Entry.ExpiresAt <= Now
            || Entry.ExpiresAt + RenewalInterval > Now + Lifetime
        {
            return false;
        }
        let Previous = Entry.ExpiresAt;
        Entry.ExpiresAt = Now + Lifetime;
        if self.Persist(&Entries).is_err() {
            if let Some(Entry) = Entries.get_mut(&Digest(Identifier.as_bytes())) {
                Entry.ExpiresAt = Previous;
            }
            return false;
        }
        true
    }
    /// The key ID of an unexpired session and when it expires, in seconds
    /// since the epoch.
    pub(crate) fn Key(&self, Identifier: &str) -> Option<(String, u64)> {
        self.KeyAt(Identifier, WallSeconds())
    }
    pub(crate) fn Close(&self, Identifier: &str) -> Result<()> {
        let mut Entries = self.Entries.lock().expect("Browser session table");
        if Entries.remove(&Digest(Identifier.as_bytes())).is_some() {
            self.Persist(&Entries)?;
        }
        Ok(())
    }
    fn OpenAt(&self, KeyId: &str, Lifetime: Duration, Remember: bool, Now: u64) -> Result<String> {
        // Two version 4 UUIDs carry 244 bits from the operating system generator.
        let Identifier = format!("{}{}", Id().replace('-', ""), Id().replace('-', ""));
        let Name = Digest(Identifier.as_bytes());
        let mut Entries = self.Entries.lock().expect("Browser session table");
        Entries.retain(|_, Entry| Entry.ExpiresAt > Now);
        Entries.insert(
            Name.clone(),
            Entry {
                KeyId: KeyId.into(),
                ExpiresAt: Now + Lifetime.as_secs(),
                Remember,
            },
        );
        if let Err(Fault) = self.Persist(&Entries) {
            Entries.remove(&Name);
            return Err(Fault);
        }
        Ok(Identifier)
    }
    fn KeyAt(&self, Identifier: &str, Now: u64) -> Option<(String, u64)> {
        self.Entries
            .lock()
            .expect("Browser session table")
            .get(&Digest(Identifier.as_bytes()))
            .filter(|Entry| Entry.ExpiresAt > Now)
            .map(|Entry| (Entry.KeyId.clone(), Entry.ExpiresAt))
    }
    /// Replaces the file with the table, readable by the service user only.
    fn Persist(&self, Entries: &HashMap<String, Entry>) -> Result<()> {
        let Some(File) = &self.File else {
            return Ok(());
        };
        let Table = Table {
            Sessions: Entries.clone(),
        };
        let Bytes = serde_json::to_vec(&Table)
            .map_err(|_| Fault::New("Auth.File", "Could not encode browser session table"))?;
        WritePrivate(File, &Bytes)
            .map_err(|_| Fault::New("Auth.File", "Could not write browser session table"))
    }
    /// The CSRF token depends only on the session identifier and the persistent
    /// key, so a page keeps a valid token for as long as its session exists.
    pub(crate) fn Csrf(&self, Identifier: &str) -> String {
        let mut Mac = Hmac::<Sha256>::new_from_slice(self.Key.as_bytes())
            .expect("HMAC accepts a key of any length");
        Mac.update(Identifier.as_bytes());
        Mac.finalize()
            .into_bytes()
            .iter()
            .map(|Byte| format!("{Byte:02x}"))
            .collect()
    }
}

/// Writes `bytes` to a sibling file with mode 0600 and renames it over `path`.
pub(crate) fn WritePrivate(Path: &Path, Bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut Name = Path.as_os_str().to_owned();
    Name.push(".tmp");
    let Staged = PathBuf::from(Name);
    let mut Options = std::fs::OpenOptions::new();
    Options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        Options.mode(0o600);
    }
    let mut File = Options.open(&Staged)?;
    File.write_all(Bytes)?;
    File.sync_all()?;
    std::fs::rename(&Staged, Path)
}

/// `origin` is the already authorized Origin header of the login request. The
/// cookie is scoped to the API, the only place that reads it.
pub(crate) fn SessionCookie(Identifier: &str, Origin: Option<&str>, Lifetime: Duration) -> String {
    let Secure = if Origin.is_some_and(|Origin| Origin.starts_with("https://")) {
        "; Secure"
    } else {
        ""
    };
    format!(
        "{BrowserSessionCookie}={Identifier}; HttpOnly; SameSite=Strict; Path={ApiPrefix}; Max-Age={}{Secure}",
        Lifetime.as_secs()
    )
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn IdentifiersAreRandomAndExpire() {
        let Sessions = BrowserSessions::New("k".repeat(32));
        let Now = 1_000_000;
        let Life = BrowserSessionLifetime.as_secs();
        let First = Sessions
            .OpenAt("laptop", BrowserSessionLifetime, false, Now)
            .unwrap();
        let Second = Sessions
            .OpenAt("laptop", BrowserSessionLifetime, false, Now)
            .unwrap();
        assert_ne!(First, Second);
        assert_eq!(First.len(), 64);
        assert_eq!(Sessions.KeyAt(&First, Now).unwrap().0, "laptop");
        assert!(Sessions.KeyAt("Unknown", Now).is_none());
        assert!(Sessions.KeyAt(&First, Now + Life - 1).is_some());
        assert!(Sessions.KeyAt(&First, Now + Life).is_none());
        // Opening a session removes the expired ones.
        let Later = Sessions
            .OpenAt("laptop", BrowserSessionLifetime, false, Now + Life)
            .unwrap();
        assert_eq!(Sessions.Entries.lock().unwrap().len(), 1);
        assert!(Sessions.KeyAt(&Later, Now + Life).is_some());
        Sessions.Close(&Later).unwrap();
        assert!(Sessions.KeyAt(&Later, Now + Life).is_none());
    }
    #[test]
    fn RememberedSessionsLastWhileTheyAreUsed() {
        let Sessions = BrowserSessions::New("k".repeat(32));
        let Now = 1_000_000;
        let Day = 24 * 60 * 60;
        let Life = RememberedSessionLifetime.as_secs();
        let Kept = Sessions
            .OpenAt("laptop", RememberedSessionLifetime, true, Now)
            .unwrap();
        let Plain = Sessions
            .OpenAt("laptop", BrowserSessionLifetime, false, Now)
            .unwrap();
        // Within a day of the last renewal nothing is written again.
        assert!(!Sessions.RenewAt(&Kept, Now + Day - 1));
        assert!(!Sessions.RenewAt(&Plain, Now + 60));
        assert!(Sessions.RenewAt(&Kept, Now + 300 * Day));
        assert_eq!(
            Sessions.KeyAt(&Kept, Now + 300 * Day + Life - 1).unwrap().0,
            "laptop"
        );
        assert!(Sessions.KeyAt(&Kept, Now + 300 * Day + Life).is_none());
        // An unused session still ends.
        assert!(!Sessions.RenewAt(&Kept, Now + 300 * Day + Life));
    }
    #[tokio::test]
    async fn SessionsSurviveARestartAndKeepNoIdentifier() {
        let Directory = std::env::temp_dir().join(format!("armillarium-sessions-{}", Id()));
        std::fs::create_dir_all(&Directory).unwrap();
        let File = Directory.join("browser-sessions.json");
        let Before = BrowserSessions::Load("k".repeat(32), File.clone())
            .await
            .unwrap();
        let Identifier = Before
            .Open("laptop", BrowserSessionLifetime, false)
            .unwrap();
        let Closed = Before.Open("phone", BrowserSessionLifetime, false).unwrap();
        Before.Close(&Closed).unwrap();
        let Stored = std::fs::read_to_string(&File).unwrap();
        assert!(!Stored.contains(&Identifier));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let Mode = std::fs::metadata(&File).unwrap().permissions().mode();
            assert_eq!(Mode & 0o777, 0o600);
        }
        let After = BrowserSessions::Load("k".repeat(32), File).await.unwrap();
        assert_eq!(After.Key(&Identifier).unwrap().0, "laptop");
        assert!(After.Key(&Closed).is_none());
        std::fs::remove_dir_all(Directory).unwrap();
    }
    #[test]
    fn CsrfDerivationSurvivesARestartWithTheSameKeyOnly() {
        let Before = BrowserSessions::New("a".repeat(32));
        let After = BrowserSessions::New("a".repeat(32));
        let Other = BrowserSessions::New("b".repeat(32));
        assert_eq!(Before.Csrf("Session"), After.Csrf("Session"));
        assert_ne!(Before.Csrf("Session"), Before.Csrf("another"));
        assert_ne!(Before.Csrf("Session"), Other.Csrf("Session"));
        assert_eq!(Before.Csrf("Session").len(), 64);
    }
    #[test]
    fn CookieCarriesOnlyTheIdentifierAndIsSecureForHttpsOrigins() {
        let Plain = SessionCookie("abc", Some("http://127.0.0.1:8642"), BrowserSessionLifetime);
        assert_eq!(
            Plain,
            "armillarium_session=abc; HttpOnly; SameSite=Strict; Path=/Api/V3; Max-Age=43200"
        );
        assert_eq!(SessionCookie("abc", None, BrowserSessionLifetime), Plain);
        assert!(
            SessionCookie(
                "abc",
                Some("https://armillary.example"),
                BrowserSessionLifetime
            )
            .ends_with("; Secure")
        );
        assert!(SessionCookie("abc", None, RememberedSessionLifetime).contains("Max-Age=34560000"));
    }
}
