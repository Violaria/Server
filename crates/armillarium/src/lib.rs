use ArmillaryCore::{Digest, Fault, Id, Result};
use ArmillaryProtocol::*;
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Extension, Path as RoutePath, Query, Request, State,
        rejection::JsonRejection,
    },
    http::{HeaderMap, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response, Sse, sse},
    routing::any,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

mod PasswordAuthentication;
mod ServerConfiguration;
mod Session;
pub use PasswordAuthentication::{
    HashPassword, Login, LoginFile, Logins, ReadLogins, ValidAccount, WriteLogins,
};
use PasswordAuthentication::{LoginThrottle, UnknownAccountHash, VerifyPassword};
use ServerConfiguration::PrivateSecret;
pub use ServerConfiguration::{Config, Initialize};
use Session::{
    BrowserSessionCookie, BrowserSessionLifetime, BrowserSessions, RememberedSessionLifetime,
    SessionCookie, WallSeconds,
};

pub struct Service {
    pub Config: Config,
    pub Host: Arc<ArmillaryHost::Host>,
    BrowserSessions: BrowserSessions,
    /// The account file read at each password login.
    LoginFile: PathBuf,
    LoginThrottle: LoginThrottle,
    /// Advanced whenever a key is revoked or a principal's status or access
    /// changes; open event streams then check their caller again.
    Revocations: tokio::sync::watch::Sender<u64>,
    Shutdown: CancellationToken,
}
impl std::ops::Deref for Service {
    type Target = Arc<ArmillaryHost::Host>;
    fn deref(&self) -> &Self::Target {
        &self.Host
    }
}
impl Service {
    pub async fn New(Config: Config) -> Result<Arc<Self>> {
        Self::NewWithExtensions(Config, ArmillaryHost::HostExtensions::default()).await
    }
    pub async fn NewWithExtensions(
        Config: Config,
        Extensions: ArmillaryHost::HostExtensions,
    ) -> Result<Arc<Self>> {
        Config.ValidateDashboardOrigins()?;
        if !Config.Bind.ip().is_loopback() && !Config.AllowLan {
            return Err(Fault::New(
                "Server.LanDisabled",
                "Non-loopback binding requires allowLan=true",
            ));
        }
        if !Config.BrowserKeyFile.is_absolute() {
            return Err(Fault::New("Server.Path", "Server paths must be absolute"));
        }
        if let Some(Path) = &Config.WebDirectory {
            VerifyWeb(Path).await?;
        }
        let BrowserKey = PrivateSecret(&Config.BrowserKeyFile).await?;
        let BrowserSessions = BrowserSessions::Load(
            BrowserKey,
            Config.Host.DataDir.join("browser-sessions.json"),
        )
        .await?;
        let Host = ArmillaryHost::Host::Open(Config.Host.clone(), Extensions).await?;
        if let Some(Triggers) = &Config.Triggers {
            Host.StartServiceTriggers(Triggers.clone())?;
        }
        Ok(Arc::new(Self {
            LoginFile: LoginFile(&Config),
            Config,
            Host,
            BrowserSessions,
            LoginThrottle: LoginThrottle::default(),
            Revocations: tokio::sync::watch::Sender::new(0),
            Shutdown: CancellationToken::new(),
        }))
    }
    pub async fn Stop(&self) {
        self.Host.Stop().await;
        self.Shutdown.cancel();
    }
    /// Protocol routes behind authentication; every other path is a web
    /// asset when a web directory is served, and a structured fault otherwise.
    pub fn Router(self: &Arc<Self>) -> Result<Router> {
        let Api = ApiRouter(HttpRoutes, Operations())?
            .layer(middleware::from_fn_with_state(self.clone(), Authenticate))
            .with_state(self.clone())
            .merge(CompatRouter(self.clone()));
        let Router = match &self.Config.WebDirectory {
            Some(Directory) => {
                Api.fallback_service(WebAssets(Directory, &self.Config.DashboardPeers)?)
            }
            None => Api.fallback(NotFound),
        };
        Ok(Router
            .layer(middleware::from_fn(ProtocolVersion))
            .layer(middleware::from_fn_with_state(self.clone(), DashboardCors))
            .layer(middleware::from_fn(Guard)))
    }
}

/// Serves the web directory, compressed for clients that accept it. A path
/// that names no asset answers with the same fault as an unknown API route,
/// whatever the method.
fn WebAssets(Directory: &Path, Peers: &[String]) -> Result<Router> {
    let Policy = StaticPolicy(Peers)?;
    let Assets = tower_http::services::ServeDir::new(Directory)
        .call_fallback_on_method_not_allowed(true)
        .fallback(any(NotFound));
    Ok(Router::new()
        .fallback_service(Assets)
        .layer(tower_http::compression::CompressionLayer::new())
        .layer(middleware::from_fn_with_state(Policy, StaticHeaders)))
}

/// Time allowed for open requests and event streams to finish after a stop signal.
pub const ShutdownGrace: Duration = Duration::from_secs(10);

/// Serves until `signal` resolves, then closes event streams, lets requests in
/// flight finish within `ShutdownGrace`, and stops the Host last so those
/// requests still reach it.
pub async fn Serve(
    Service: Arc<Service>,
    Listener: tokio::net::TcpListener,
    Signal: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let Streams = Service.Shutdown.clone();
    let Signalled = CancellationToken::new();
    let Draining = Signalled.clone();
    let Router = match Service.Router() {
        Ok(Router) => Router,
        Err(Fault) => {
            Service.Stop().await;
            return Err(Fault);
        }
    };
    let Serving = axum::serve(Listener, Router)
        .with_graceful_shutdown(async move {
            Signal.await;
            Streams.cancel();
            Draining.cancel();
        })
        .into_future();
    tokio::pin!(Serving);
    let Served = tokio::select! {
        Served = &mut Serving => Served,
        // Connections still open after the grace period are dropped with the
        // process; the shutdown itself has succeeded.
        _ = Signalled.cancelled() => tokio::time::timeout(ShutdownGrace, &mut Serving)
            .await
            .unwrap_or(Ok(())),
    };
    Service.Stop().await;
    Served.map_err(|Error| Fault::New("Server.Http", Error.to_string()))
}

async fn VerifyWeb(Directory: &Path) -> Result<()> {
    let Bytes = tokio::fs::read(Directory.join("manifest.json"))
        .await
        .map_err(|_| Fault::New("Web.Manifest", "Web artifact has no manifest"))?;
    let Manifest: Value = serde_json::from_slice(&Bytes)
        .map_err(|_| Fault::New("Web.Manifest", "Web manifest is invalid"))?;
    if Manifest["ProtocolVersion"] != CurrentProtocolVersion {
        return Err(Fault::New(
            "Web.Protocol",
            "Web artifact has incompatible protocol",
        ));
    }
    let Files = Manifest["Files"]
        .as_object()
        .ok_or_else(|| Fault::New("Web.Manifest", "Web manifest has no files"))?;
    if !Files.contains_key("index.html") {
        return Err(Fault::New("Web.Manifest", "Web artifact has no index"));
    }
    let Root = Directory
        .canonicalize()
        .map_err(|_| Fault::New("Web.Manifest", "Web directory is unavailable"))?;
    for (Name, Hash) in Files {
        let Path = Root
            .join(Name)
            .canonicalize()
            .map_err(|_| Fault::New("Web.Missing", "Web artifact file is missing"))?;
        if !Path.starts_with(&Root) {
            return Err(Fault::New(
                "Web.Path",
                "Web artifact path leaves its directory",
            ));
        }
        let Bytes = tokio::fs::read(Path)
            .await
            .map_err(|_| Fault::New("Web.Missing", "Web artifact file is missing"))?;
        if Some(Digest(&Bytes).as_str()) != Hash.as_str() {
            return Err(Fault::New(
                "Web.Corrupt",
                "Web artifact checksum does not match",
            ));
        }
    }
    Ok(())
}

mod Http;
use Http::*;
