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

pub(crate) const BROWSER_SESSION_COOKIE: &str = "armillarium_session";
/// Lifetime of a session opened without asking to stay signed in.
pub(crate) const BROWSER_SESSION_LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);
/// Lifetime of a session whose password login asked to stay signed in,
/// counted from its last use: the longest cookie browsers keep.
pub(crate) const REMEMBERED_SESSION_LIFETIME: Duration = Duration::from_secs(400 * 24 * 60 * 60);
/// A remembered session in use is renewed at most this often.
const RENEWAL_INTERVAL: u64 = 24 * 60 * 60;

/// Seconds since the epoch; a clock before the epoch reads as the epoch.
pub(crate) fn wallSeconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    keyId: String,
    /// Seconds since the epoch.
    expiresAt: u64,
    /// Each use renews the session for another `REMEMBERED_SESSION_LIFETIME`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    remember: bool,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Table {
    /// Keyed by the identifier digest, so the file reveals no identifier.
    sessions: HashMap<String, Entry>,
}

pub(crate) struct BrowserSessions {
    key: String,
    /// Where the table is kept; a table without a file lives in memory only.
    file: Option<PathBuf>,
    entries: Mutex<HashMap<String, Entry>>,
}
impl BrowserSessions {
    /// A table kept in memory only.
    #[cfg(test)]
    pub(crate) fn new(key: String) -> Self {
        Self {
            key,
            file: None,
            entries: Mutex::new(HashMap::new()),
        }
    }
    /// The table kept in `file`, with the sessions that have not expired.
    pub(crate) async fn load(key: String, file: PathBuf) -> Result<Self> {
        let mut entries = match tokio::fs::read(&file).await {
            Ok(bytes) => {
                serde_json::from_slice::<Table>(&bytes)
                    .map_err(|_| {
                        Fault::new("auth.file", "Browser session table is not valid")
                            .param("path", json!(file.display().to_string()))
                    })?
                    .sessions
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(_) => {
                return Err(
                    Fault::new("auth.file", "Could not read browser session table")
                        .param("path", json!(file.display().to_string())),
                );
            }
        };
        let now = wallSeconds();
        entries.retain(|_, entry| entry.expiresAt > now);
        Ok(Self {
            key,
            file: Some(file),
            entries: Mutex::new(entries),
        })
    }
    /// Opens a session bound to `keyId` for `lifetime`; a remembered session
    /// lasts `REMEMBERED_SESSION_LIFETIME` from its last use instead.
    pub(crate) fn open(&self, keyId: &str, lifetime: Duration, remember: bool) -> Result<String> {
        self.openAt(keyId, lifetime, remember, wallSeconds())
    }
    /// Extends a remembered session in use; true when its cookie should be
    /// sent again with the new lifetime.
    pub(crate) fn renew(&self, identifier: &str) -> bool {
        self.renewAt(identifier, wallSeconds())
    }
    fn renewAt(&self, identifier: &str, now: u64) -> bool {
        let lifetime = REMEMBERED_SESSION_LIFETIME.as_secs();
        let mut entries = self.entries.lock().expect("Browser session table");
        let Some(entry) = entries.get_mut(&digest(identifier.as_bytes())) else {
            return false;
        };
        if !entry.remember
            || entry.expiresAt <= now
            || entry.expiresAt + RENEWAL_INTERVAL > now + lifetime
        {
            return false;
        }
        let previous = entry.expiresAt;
        entry.expiresAt = now + lifetime;
        if self.persist(&entries).is_err() {
            if let Some(entry) = entries.get_mut(&digest(identifier.as_bytes())) {
                entry.expiresAt = previous;
            }
            return false;
        }
        true
    }
    /// The key ID of an unexpired session and when it expires, in seconds
    /// since the epoch.
    pub(crate) fn key(&self, identifier: &str) -> Option<(String, u64)> {
        self.keyAt(identifier, wallSeconds())
    }
    pub(crate) fn close(&self, identifier: &str) -> Result<()> {
        let mut entries = self.entries.lock().expect("Browser session table");
        if entries.remove(&digest(identifier.as_bytes())).is_some() {
            self.persist(&entries)?;
        }
        Ok(())
    }
    fn openAt(&self, keyId: &str, lifetime: Duration, remember: bool, now: u64) -> Result<String> {
        // Two version 4 UUIDs carry 244 bits from the operating system generator.
        let identifier = format!("{}{}", id().replace('-', ""), id().replace('-', ""));
        let name = digest(identifier.as_bytes());
        let mut entries = self.entries.lock().expect("Browser session table");
        entries.retain(|_, entry| entry.expiresAt > now);
        entries.insert(
            name.clone(),
            Entry {
                keyId: keyId.into(),
                expiresAt: now + lifetime.as_secs(),
                remember,
            },
        );
        if let Err(fault) = self.persist(&entries) {
            entries.remove(&name);
            return Err(fault);
        }
        Ok(identifier)
    }
    fn keyAt(&self, identifier: &str, now: u64) -> Option<(String, u64)> {
        self.entries
            .lock()
            .expect("Browser session table")
            .get(&digest(identifier.as_bytes()))
            .filter(|entry| entry.expiresAt > now)
            .map(|entry| (entry.keyId.clone(), entry.expiresAt))
    }
    /// Replaces the file with the table, readable by the service user only.
    fn persist(&self, entries: &HashMap<String, Entry>) -> Result<()> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        let table = Table {
            sessions: entries.clone(),
        };
        let bytes = serde_json::to_vec(&table)
            .map_err(|_| Fault::new("auth.file", "Could not encode browser session table"))?;
        writePrivate(file, &bytes)
            .map_err(|_| Fault::new("auth.file", "Could not write browser session table"))
    }
    /// The CSRF token depends only on the session identifier and the persistent
    /// key, so a page keeps a valid token for as long as its session exists.
    pub(crate) fn csrf(&self, identifier: &str) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(self.key.as_bytes())
            .expect("HMAC accepts a key of any length");
        mac.update(identifier.as_bytes());
        mac.finalize()
            .into_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

/// Writes `bytes` to a sibling file with mode 0600 and renames it over `path`.
pub(crate) fn writePrivate(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut name = path.as_os_str().to_owned();
    name.push(".tmp");
    let staged = PathBuf::from(name);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&staged)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&staged, path)
}

/// `origin` is the already authorized Origin header of the login request. The
/// cookie is scoped to the API, the only place that reads it.
pub(crate) fn sessionCookie(identifier: &str, origin: Option<&str>, lifetime: Duration) -> String {
    let secure = if origin.is_some_and(|origin| origin.starts_with("https://")) {
        "; Secure"
    } else {
        ""
    };
    format!(
        "{BROWSER_SESSION_COOKIE}={identifier}; HttpOnly; SameSite=Strict; Path={API_PREFIX}; Max-Age={}{secure}",
        lifetime.as_secs()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identifiersAreRandomAndExpire() {
        let sessions = BrowserSessions::new("k".repeat(32));
        let now = 1_000_000;
        let life = BROWSER_SESSION_LIFETIME.as_secs();
        let first = sessions
            .openAt("laptop", BROWSER_SESSION_LIFETIME, false, now)
            .unwrap();
        let second = sessions
            .openAt("laptop", BROWSER_SESSION_LIFETIME, false, now)
            .unwrap();
        assert_ne!(first, second);
        assert_eq!(first.len(), 64);
        assert_eq!(sessions.keyAt(&first, now).unwrap().0, "laptop");
        assert!(sessions.keyAt("unknown", now).is_none());
        assert!(sessions.keyAt(&first, now + life - 1).is_some());
        assert!(sessions.keyAt(&first, now + life).is_none());
        // Opening a session removes the expired ones.
        let later = sessions
            .openAt("laptop", BROWSER_SESSION_LIFETIME, false, now + life)
            .unwrap();
        assert_eq!(sessions.entries.lock().unwrap().len(), 1);
        assert!(sessions.keyAt(&later, now + life).is_some());
        sessions.close(&later).unwrap();
        assert!(sessions.keyAt(&later, now + life).is_none());
    }
    #[test]
    fn rememberedSessionsLastWhileTheyAreUsed() {
        let sessions = BrowserSessions::new("k".repeat(32));
        let now = 1_000_000;
        let day = 24 * 60 * 60;
        let life = REMEMBERED_SESSION_LIFETIME.as_secs();
        let kept = sessions
            .openAt("laptop", REMEMBERED_SESSION_LIFETIME, true, now)
            .unwrap();
        let plain = sessions
            .openAt("laptop", BROWSER_SESSION_LIFETIME, false, now)
            .unwrap();
        // Within a day of the last renewal nothing is written again.
        assert!(!sessions.renewAt(&kept, now + day - 1));
        assert!(!sessions.renewAt(&plain, now + 60));
        assert!(sessions.renewAt(&kept, now + 300 * day));
        assert_eq!(
            sessions.keyAt(&kept, now + 300 * day + life - 1).unwrap().0,
            "laptop"
        );
        assert!(sessions.keyAt(&kept, now + 300 * day + life).is_none());
        // An unused session still ends.
        assert!(!sessions.renewAt(&kept, now + 300 * day + life));
    }
    #[tokio::test]
    async fn sessionsSurviveARestartAndKeepNoIdentifier() {
        let directory = std::env::temp_dir().join(format!("armillarium-sessions-{}", id()));
        std::fs::create_dir_all(&directory).unwrap();
        let file = directory.join("browser-sessions.json");
        let before = BrowserSessions::load("k".repeat(32), file.clone())
            .await
            .unwrap();
        let identifier = before
            .open("laptop", BROWSER_SESSION_LIFETIME, false)
            .unwrap();
        let closed = before
            .open("phone", BROWSER_SESSION_LIFETIME, false)
            .unwrap();
        before.close(&closed).unwrap();
        let stored = std::fs::read_to_string(&file).unwrap();
        assert!(!stored.contains(&identifier));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let after = BrowserSessions::load("k".repeat(32), file).await.unwrap();
        assert_eq!(after.key(&identifier).unwrap().0, "laptop");
        assert!(after.key(&closed).is_none());
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn csrfDerivationSurvivesARestartWithTheSameKeyOnly() {
        let before = BrowserSessions::new("a".repeat(32));
        let after = BrowserSessions::new("a".repeat(32));
        let other = BrowserSessions::new("b".repeat(32));
        assert_eq!(before.csrf("session"), after.csrf("session"));
        assert_ne!(before.csrf("session"), before.csrf("another"));
        assert_ne!(before.csrf("session"), other.csrf("session"));
        assert_eq!(before.csrf("session").len(), 64);
    }
    #[test]
    fn cookieCarriesOnlyTheIdentifierAndIsSecureForHttpsOrigins() {
        let plain = sessionCookie(
            "abc",
            Some("http://127.0.0.1:8642"),
            BROWSER_SESSION_LIFETIME,
        );
        assert_eq!(
            plain,
            "armillarium_session=abc; HttpOnly; SameSite=Strict; Path=/api/v2; Max-Age=43200"
        );
        assert_eq!(sessionCookie("abc", None, BROWSER_SESSION_LIFETIME), plain);
        assert!(
            sessionCookie(
                "abc",
                Some("https://armillary.example"),
                BROWSER_SESSION_LIFETIME
            )
            .ends_with("; Secure")
        );
        assert!(
            sessionCookie("abc", None, REMEMBERED_SESSION_LIFETIME).contains("Max-Age=34560000")
        );
    }
}
