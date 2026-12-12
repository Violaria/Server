use super::*;

/// The Server's settings beside the Host's. One document carries both: the
/// Host's fields sit at the top level of the same object.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub Bind: SocketAddr,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub DeviceEndpoint: Option<DeviceEndpointConfig>,
    pub AllowLan: bool,
    /// The private key browser sessions derive their CSRF tokens from.
    pub BrowserKeyFile: PathBuf,
    #[serde(default)]
    pub AllowedOrigins: Vec<String>,
    /// Origins this browser dashboard may observe.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub DashboardPeers: Vec<String>,
    /// Dashboard origins allowed to read this Host's attention with a key.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub DashboardReaders: Vec<String>,
    #[serde(default)]
    pub Triggers: Option<ArmillaryServerCore::TriggerConfig>,
    #[serde(default)]
    pub WebDirectory: Option<PathBuf>,
    #[serde(flatten)]
    pub Host: ArmillaryServerCore::HostConfig,
}
const DashboardLimit: usize = 8;

fn DashboardOrigin(Value: &str) -> bool {
    let Ok(Uri) = Value.parse::<axum::http::Uri>() else {
        return false;
    };
    let (Some(Scheme), Some(Authority)) = (Uri.scheme_str(), Uri.authority()) else {
        return false;
    };
    if Value != format!("{Scheme}://{Authority}")
        || !Value.bytes().all(|Byte| {
            Byte.is_ascii_lowercase() || Byte.is_ascii_digit() || b":/.-[]".contains(&Byte)
        })
        || Authority.port_u16()
            == match Scheme {
                "https" => Some(443),
                "http" => Some(80),
                _ => return false,
            }
    {
        return false;
    }
    Scheme == "https"
        || Authority.host() == "localhost"
        || Authority
            .host()
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|Ip| Ip.is_loopback())
}

impl Config {
    pub(crate) fn ValidateDashboardOrigins(&self) -> Result<()> {
        for Origins in [&self.DashboardPeers, &self.DashboardReaders] {
            if Origins.len() > DashboardLimit
                || !Origins.iter().all(|Origin| DashboardOrigin(Origin))
            {
                return Err(Fault::New(
                    "Server.Config",
                    "Dashboard origins must be exact HTTPS or loopback HTTP origins, with at most eight per list",
                ));
            }
        }
        Ok(())
    }

    pub async fn Read(Path: &Path) -> Result<Self> {
        let Bytes = tokio::fs::read(Path)
            .await
            .map_err(|Error| Fault::New("Server.Config", Error.to_string()))?;
        serde_json::from_slice(&Bytes)
            .map_err(|Error| Fault::New("Server.Config", Error.to_string()))
    }
    /// The configuration read when the command names none.
    pub fn DefaultPath() -> Result<PathBuf> {
        Ok(ConfigDirectory()?.join("server.json"))
    }
    /// The path the command names, else the default one.
    pub fn Path(Named: Option<PathBuf>) -> Result<PathBuf> {
        Named.map_or_else(Self::DefaultPath, Ok)
    }
    /// The configuration a document naming only the required fields reads as,
    /// so every omitted field takes the default its owner declares.
    pub fn Initial() -> Result<Self> {
        let ConfigDir = ConfigDirectory()?;
        let DataDir = BaseDirectory("XDG_DATA_HOME", ".local/share")?.join("armillarium");
        serde_json::from_value(json!({
            "Bind": SocketAddr::from(([127, 0, 0, 1], 8642)),
            "AllowLan": false,
            "BrowserKeyFile": ConfigDir.join("browser-session.key"),
            "DataDir": DataDir,
        }))
        .map_err(|Error| Fault::New("Server.Config", Error.to_string()))
    }
}
/// The directory that holds the default configuration and its secrets.
fn ConfigDirectory() -> Result<PathBuf> {
    Ok(BaseDirectory("XDG_CONFIG_HOME", ".config")?.join("armillarium"))
}
/// An XDG base directory: the variable when set, else its standard place
/// under the home directory. Without either there is no place to name.
fn BaseDirectory(Variable: &str, UnderHome: &str) -> Result<PathBuf> {
    BaseDirectoryFrom(
        std::env::var_os(Variable),
        std::env::var_os("HOME"),
        Variable,
        UnderHome,
    )
}
fn BaseDirectoryFrom(
    Named: Option<std::ffi::OsString>,
    Home: Option<std::ffi::OsString>,
    Variable: &str,
    UnderHome: &str,
) -> Result<PathBuf> {
    if let Some(Named) = Named {
        return Ok(PathBuf::from(Named));
    }
    let Home = Home.ok_or_else(|| {
        Fault::New(
            "Server.Config",
            format!("Neither {Variable} nor HOME is set"),
        )
    })?;
    Ok(PathBuf::from(Home).join(UnderHome))
}
pub async fn Initialize(Path: &Path) -> Result<()> {
    if Path.exists() {
        return Err(Fault::New("Server.Exists", "Configuration already exists"));
    }
    let mut Config = Config::Initial()?;
    if let Some(Parent) = Path.parent() {
        tokio::fs::create_dir_all(Parent)
            .await
            .map_err(|Error| Fault::New("Server.Config", Error.to_string()))?;
        Config.BrowserKeyFile = Parent.join("browser-session.key");
    }
    PrivateSecret(&Config.BrowserKeyFile).await?;
    let mut Options = tokio::fs::OpenOptions::new();
    Options.write(true).create_new(true);
    #[cfg(unix)]
    Options.mode(0o600);
    use tokio::io::AsyncWriteExt;
    let mut File = Options
        .open(Path)
        .await
        .map_err(|Error| Fault::New("Server.Config", Error.to_string()))?;
    File.write_all(
        &serde_json::to_vec_pretty(&Config)
            .map_err(|Error| Fault::New("Server.Config", Error.to_string()))?,
    )
    .await
    .map_err(|Error| Fault::New("Server.Config", Error.to_string()))?;
    Ok(())
}
/// Reads a private secret file, creating it with a fresh random value when absent.
pub(crate) async fn PrivateSecret(Path: &Path) -> Result<String> {
    if !Path.exists() {
        if let Some(Parent) = Path.parent() {
            tokio::fs::create_dir_all(Parent).await.map_err(|_| {
                Fault::New("Auth.File", "Could not create authentication directory")
            })?;
        }
        let Token = format!("{}{}", Id().replace('-', ""), Id().replace('-', ""));
        let mut Options = tokio::fs::OpenOptions::new();
        Options.write(true).create_new(true);
        #[cfg(unix)]
        Options.mode(0o600);
        use tokio::io::AsyncWriteExt;
        let mut File = Options
            .open(Path)
            .await
            .map_err(|_| Fault::New("Auth.File", "Could not create authentication file"))?;
        File.write_all(Token.as_bytes())
            .await
            .map_err(|_| Fault::New("Auth.File", "Could not write authentication file"))?;
        File.sync_all()
            .await
            .map_err(|_| Fault::New("Auth.File", "Could not sync authentication file"))?;
    }
    let Meta = tokio::fs::metadata(Path)
        .await
        .map_err(|_| Fault::New("Auth.File", "Authentication file is unavailable"))?;
    if !Meta.is_file() || Meta.len() > 16384 {
        return Err(Fault::New(
            "Auth.File",
            "Authentication file has invalid type or size",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if Meta.permissions().mode() & 0o077 != 0 {
            return Err(Fault::New(
                "Auth.Permissions",
                "Authentication file must have mode 0600",
            ));
        }
    }
    let Token = tokio::fs::read_to_string(Path)
        .await
        .map_err(|_| Fault::New("Auth.File", "Authentication file is unavailable"))?;
    let Token = Token.trim();
    if Token.len() < 32
        || !Token
            .bytes()
            .all(|Byte| Byte.is_ascii_alphanumeric() || Byte == b'-' || Byte == b'_')
    {
        return Err(Fault::New(
            "Auth.Invalid",
            "A private secret must be at least 32 URL-safe characters",
        ));
    }
    Ok(Token.into())
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Document() -> Value {
        json!({
            "Bind": "127.0.0.1:8642",
            "AllowLan": false,
            "BrowserKeyFile": "/etc/armillarium/browser-session.key",
            "DataDir": "/var/lib/armillarium",
        })
    }
    #[test]
    fn HostFieldsShareTheTopLevelOfTheServerDocument() {
        let mut Value = Document();
        Value["Workspaces"] = json!({"main": "/srv/main"});
        Value["Jobs"] = json!(null);
        Value["webDirectory"] = json!("/srv/web");
        let Config: Config = serde_json::from_value(Value).unwrap();
        assert_eq!(Config.Host.DataDir, PathBuf::from("/var/lib/armillarium"));
        assert_eq!(Config.Host.Workspaces["main"], PathBuf::from("/srv/main"));
        assert_eq!(Config.WebDirectory, Some(PathBuf::from("/srv/web")));
        let Written = serde_json::to_value(&Config).unwrap();
        assert_eq!(Written["DataDir"], "/var/lib/armillarium");
        assert_eq!(Written["Workspaces"]["main"], "/srv/main");
        assert!(Written.get("Host").is_none());
        let Reread: Config = serde_json::from_value(Written.clone()).unwrap();
        assert_eq!(serde_json::to_value(&Reread).unwrap(), Written);
    }
    #[test]
    fn UnknownAndMissingFieldsAreRejected() {
        let mut Unknown = Document();
        Unknown["dataDirectory"] = json!("/var/lib/other");
        assert!(serde_json::from_value::<Config>(Unknown).is_err());
        let mut Missing = Document();
        Missing.as_object_mut().unwrap().remove("DataDir");
        assert!(serde_json::from_value::<Config>(Missing).is_err());
    }
    #[test]
    fn BaseDirectoryWithoutItsVariableOrHomeIsAFault() {
        let Named = BaseDirectoryFrom(Some("/etc/xdg".into()), None, "XDG_CONFIG_HOME", ".config");
        assert_eq!(Named.unwrap(), PathBuf::from("/etc/xdg"));
        let UnderHome = BaseDirectoryFrom(
            None,
            Some("/home/user".into()),
            "XDG_CONFIG_HOME",
            ".config",
        );
        assert_eq!(UnderHome.unwrap(), PathBuf::from("/home/user/.config"));
        let Err(Fault) = BaseDirectoryFrom(None, None, "XDG_CONFIG_HOME", ".config") else {
            panic!("A missing home directory must be a fault");
        };
        assert_eq!(Fault.Code, "Server.Config");
    }
    #[test]
    fn DashboardOriginsAreExactAndUseSecureTransport() {
        for Origin in [
            "https://dashboard.example",
            "https://dashboard.example:8642",
            "http://127.0.0.1:8642",
            "http://[::1]:8642",
        ] {
            assert!(DashboardOrigin(Origin), "{Origin}");
        }
        for Origin in [
            "*",
            "https://*.example",
            "https://dashboard.example/",
            "https://dashboard.example?key=value",
            "https://dashboard.example;style-src",
            "https://user@dashboard.example",
            "https://dashboard.example:443",
            "http://dashboard.example",
        ] {
            assert!(!DashboardOrigin(Origin), "{Origin}");
        }
    }

    #[test]
    fn InitialConfigurationTakesTheDeclaredDefaults() {
        let Config = Config::Initial().unwrap();
        assert!(Config.Bind.ip().is_loopback());
        assert!(Config.Host.Workspaces.is_empty());
        assert!(Config.Triggers.is_none() && Config.WebDirectory.is_none());
    }
}
