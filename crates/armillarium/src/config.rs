use super::*;

/// The Server's settings beside the Host's. One document carries both: the
/// Host's fields sit at the top level of the same object.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub bind: SocketAddr,
    pub allowLan: bool,
    /// The private key browser sessions derive their CSRF tokens from.
    pub browserKeyFile: PathBuf,
    #[serde(default)]
    pub allowedOrigins: Vec<String>,
    /// Origins this browser dashboard may observe.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dashboardPeers: Vec<String>,
    /// Dashboard origins allowed to read this Host's attention with a key.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dashboardReaders: Vec<String>,
    #[serde(default)]
    pub triggers: Option<armillaryHost::TriggerConfig>,
    #[serde(default)]
    pub webDirectory: Option<PathBuf>,
    #[serde(flatten)]
    pub host: armillaryHost::HostConfig,
}
const DASHBOARD_LIMIT: usize = 8;

fn dashboardOrigin(value: &str) -> bool {
    let Ok(uri) = value.parse::<axum::http::Uri>() else {
        return false;
    };
    let (Some(scheme), Some(authority)) = (uri.scheme_str(), uri.authority()) else {
        return false;
    };
    if value != format!("{scheme}://{authority}")
        || !value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b":/.-[]".contains(&byte)
        })
        || authority.port_u16()
            == match scheme {
                "https" => Some(443),
                "http" => Some(80),
                _ => return false,
            }
    {
        return false;
    }
    scheme == "https"
        || authority.host() == "localhost"
        || authority
            .host()
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

impl Config {
    pub(crate) fn validateDashboardOrigins(&self) -> Result<()> {
        for origins in [&self.dashboardPeers, &self.dashboardReaders] {
            if origins.len() > DASHBOARD_LIMIT
                || !origins.iter().all(|origin| dashboardOrigin(origin))
            {
                return Err(Fault::new(
                    "server.config",
                    "Dashboard origins must be exact HTTPS or loopback HTTP origins, with at most eight per list",
                ));
            }
        }
        Ok(())
    }

    pub async fn read(path: &Path) -> Result<Self> {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|error| Fault::new("server.config", error.to_string()))?;
        serde_json::from_slice(&bytes)
            .map_err(|error| Fault::new("server.config", error.to_string()))
    }
    /// The configuration read when the command names none.
    pub fn defaultPath() -> Result<PathBuf> {
        Ok(configDirectory()?.join("server.json"))
    }
    /// The path the command names, else the default one.
    pub fn path(named: Option<PathBuf>) -> Result<PathBuf> {
        named.map_or_else(Self::defaultPath, Ok)
    }
    /// The configuration a document naming only the required fields reads as,
    /// so every omitted field takes the default its owner declares.
    pub fn initial() -> Result<Self> {
        let configDir = configDirectory()?;
        let dataDir = baseDirectory("XDG_DATA_HOME", ".local/share")?.join("armillarium");
        serde_json::from_value(json!({
            "bind": SocketAddr::from(([127, 0, 0, 1], 8642)),
            "allowLan": false,
            "browserKeyFile": configDir.join("browser-session.key"),
            "dataDir": dataDir,
        }))
        .map_err(|error| Fault::new("server.config", error.to_string()))
    }
}
/// The directory that holds the default configuration and its secrets.
fn configDirectory() -> Result<PathBuf> {
    Ok(baseDirectory("XDG_CONFIG_HOME", ".config")?.join("armillarium"))
}
/// An XDG base directory: the variable when set, else its standard place
/// under the home directory. Without either there is no place to name.
fn baseDirectory(variable: &str, underHome: &str) -> Result<PathBuf> {
    baseDirectoryFrom(
        std::env::var_os(variable),
        std::env::var_os("HOME"),
        variable,
        underHome,
    )
}
fn baseDirectoryFrom(
    named: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
    variable: &str,
    underHome: &str,
) -> Result<PathBuf> {
    if let Some(named) = named {
        return Ok(PathBuf::from(named));
    }
    let home = home.ok_or_else(|| {
        Fault::new(
            "server.config",
            format!("Neither {variable} nor HOME is set"),
        )
    })?;
    Ok(PathBuf::from(home).join(underHome))
}
pub async fn initialize(path: &Path) -> Result<()> {
    if path.exists() {
        return Err(Fault::new("server.exists", "Configuration already exists"));
    }
    let mut config = Config::initial()?;
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| Fault::new("server.config", error.to_string()))?;
        config.browserKeyFile = parent.join("browser-session.key");
    }
    privateSecret(&config.browserKeyFile).await?;
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    use tokio::io::AsyncWriteExt;
    let mut file = options
        .open(path)
        .await
        .map_err(|error| Fault::new("server.config", error.to_string()))?;
    file.write_all(
        &serde_json::to_vec_pretty(&config)
            .map_err(|error| Fault::new("server.config", error.to_string()))?,
    )
    .await
    .map_err(|error| Fault::new("server.config", error.to_string()))?;
    Ok(())
}
/// Reads a private secret file, creating it with a fresh random value when absent.
pub(crate) async fn privateSecret(path: &Path) -> Result<String> {
    if !path.exists() {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|_| {
                Fault::new("auth.file", "Could not create authentication directory")
            })?;
        }
        let token = format!("{}{}", id().replace('-', ""), id().replace('-', ""));
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        use tokio::io::AsyncWriteExt;
        let mut file = options
            .open(path)
            .await
            .map_err(|_| Fault::new("auth.file", "Could not create authentication file"))?;
        file.write_all(token.as_bytes())
            .await
            .map_err(|_| Fault::new("auth.file", "Could not write authentication file"))?;
        file.sync_all()
            .await
            .map_err(|_| Fault::new("auth.file", "Could not sync authentication file"))?;
    }
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|_| Fault::new("auth.file", "Authentication file is unavailable"))?;
    if !meta.is_file() || meta.len() > 16384 {
        return Err(Fault::new(
            "auth.file",
            "Authentication file has invalid type or size",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(Fault::new(
                "auth.permissions",
                "Authentication file must have mode 0600",
            ));
        }
    }
    let token = tokio::fs::read_to_string(path)
        .await
        .map_err(|_| Fault::new("auth.file", "Authentication file is unavailable"))?;
    let token = token.trim();
    if token.len() < 32
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(Fault::new(
            "auth.invalid",
            "A private secret must be at least 32 URL-safe characters",
        ));
    }
    Ok(token.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn document() -> Value {
        json!({
            "bind": "127.0.0.1:8642",
            "allowLan": false,
            "browserKeyFile": "/etc/armillarium/browser-session.key",
            "dataDir": "/var/lib/armillarium",
        })
    }
    #[test]
    fn hostFieldsShareTheTopLevelOfTheServerDocument() {
        let mut value = document();
        value["workspaces"] = json!({"main": "/srv/main"});
        value["jobs"] = json!(null);
        value["webDirectory"] = json!("/srv/web");
        let config: Config = serde_json::from_value(value).unwrap();
        assert_eq!(config.host.dataDir, PathBuf::from("/var/lib/armillarium"));
        assert_eq!(config.host.workspaces["main"], PathBuf::from("/srv/main"));
        assert_eq!(config.webDirectory, Some(PathBuf::from("/srv/web")));
        let written = serde_json::to_value(&config).unwrap();
        assert_eq!(written["dataDir"], "/var/lib/armillarium");
        assert_eq!(written["workspaces"]["main"], "/srv/main");
        assert!(written.get("host").is_none());
        let reread: Config = serde_json::from_value(written.clone()).unwrap();
        assert_eq!(serde_json::to_value(&reread).unwrap(), written);
    }
    #[test]
    fn unknownAndMissingFieldsAreRejected() {
        let mut unknown = document();
        unknown["dataDirectory"] = json!("/var/lib/other");
        assert!(serde_json::from_value::<Config>(unknown).is_err());
        let mut missing = document();
        missing.as_object_mut().unwrap().remove("dataDir");
        assert!(serde_json::from_value::<Config>(missing).is_err());
    }
    #[test]
    fn baseDirectoryWithoutItsVariableOrHomeIsAFault() {
        let named = baseDirectoryFrom(Some("/etc/xdg".into()), None, "XDG_CONFIG_HOME", ".config");
        assert_eq!(named.unwrap(), PathBuf::from("/etc/xdg"));
        let underHome = baseDirectoryFrom(
            None,
            Some("/home/user".into()),
            "XDG_CONFIG_HOME",
            ".config",
        );
        assert_eq!(underHome.unwrap(), PathBuf::from("/home/user/.config"));
        let Err(fault) = baseDirectoryFrom(None, None, "XDG_CONFIG_HOME", ".config") else {
            panic!("A missing home directory must be a fault");
        };
        assert_eq!(fault.code, "server.config");
    }
    #[test]
    fn dashboardOriginsAreExactAndUseSecureTransport() {
        for origin in [
            "https://dashboard.example",
            "https://dashboard.example:8642",
            "http://127.0.0.1:8642",
            "http://[::1]:8642",
        ] {
            assert!(dashboardOrigin(origin), "{origin}");
        }
        for origin in [
            "*",
            "https://*.example",
            "https://dashboard.example/",
            "https://dashboard.example?key=value",
            "https://dashboard.example;style-src",
            "https://user@dashboard.example",
            "https://dashboard.example:443",
            "http://dashboard.example",
        ] {
            assert!(!dashboardOrigin(origin), "{origin}");
        }
    }

    #[test]
    fn initialConfigurationTakesTheDeclaredDefaults() {
        let config = Config::initial().unwrap();
        assert!(config.bind.ip().is_loopback());
        assert!(config.host.workspaces.is_empty());
        assert!(config.triggers.is_none() && config.webDirectory.is_none());
    }
}
