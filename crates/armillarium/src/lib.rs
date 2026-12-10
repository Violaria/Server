use ArmillaryCore::{Fault, Result, digest, id};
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

mod ServerConfiguration;
mod PasswordAuthentication;
mod Session;
use ServerConfiguration::privateSecret;
pub use ServerConfiguration::{Config, initialize};
pub use PasswordAuthentication::{Login, Logins, hashPassword, loginFile, readLogins, validAccount, writeLogins};
use PasswordAuthentication::{LoginThrottle, UNKNOWN_ACCOUNT_HASH, verifyPassword};
use Session::{
    BROWSER_SESSION_COOKIE, BROWSER_SESSION_LIFETIME, BrowserSessions, REMEMBERED_SESSION_LIFETIME,
    sessionCookie, wallSeconds,
};

pub struct Service {
    pub config: Config,
    pub host: Arc<ArmillaryHost::Host>,
    browserSessions: BrowserSessions,
    /// The account file read at each password login.
    loginFile: PathBuf,
    loginThrottle: LoginThrottle,
    /// Advanced whenever a key is revoked or a principal's status or access
    /// changes; open event streams then check their caller again.
    revocations: tokio::sync::watch::Sender<u64>,
    shutdown: CancellationToken,
}
impl std::ops::Deref for Service {
    type Target = Arc<ArmillaryHost::Host>;
    fn deref(&self) -> &Self::Target {
        &self.host
    }
}
impl Service {
    pub async fn new(config: Config) -> Result<Arc<Self>> {
        Self::newWithExtensions(config, ArmillaryHost::HostExtensions::default()).await
    }
    pub async fn newWithExtensions(
        config: Config,
        extensions: ArmillaryHost::HostExtensions,
    ) -> Result<Arc<Self>> {
        config.validateDashboardOrigins()?;
        if !config.bind.ip().is_loopback() && !config.allowLan {
            return Err(Fault::new(
                "server.lanDisabled",
                "Non-loopback binding requires allowLan=true",
            ));
        }
        if !config.browserKeyFile.is_absolute() {
            return Err(Fault::new("server.path", "Server paths must be absolute"));
        }
        if let Some(path) = &config.webDirectory {
            verifyWeb(path).await?;
        }
        let browserKey = privateSecret(&config.browserKeyFile).await?;
        let browserSessions = BrowserSessions::load(
            browserKey,
            config.host.dataDir.join("browser-sessions.json"),
        )
        .await?;
        let host = ArmillaryHost::Host::open(config.host.clone(), extensions).await?;
        if let Some(triggers) = &config.triggers {
            host.startServiceTriggers(triggers.clone())?;
        }
        Ok(Arc::new(Self {
            loginFile: loginFile(&config),
            config,
            host,
            browserSessions,
            loginThrottle: LoginThrottle::default(),
            revocations: tokio::sync::watch::Sender::new(0),
            shutdown: CancellationToken::new(),
        }))
    }
    pub async fn stop(&self) {
        self.host.stop().await;
        self.shutdown.cancel();
    }
    /// Protocol routes behind authentication; every other path is a web
    /// asset when a web directory is served, and a structured fault otherwise.
    pub fn router(self: &Arc<Self>) -> Result<Router> {
        let api = apiRouter(HttpRoutes, operations())?
            .layer(middleware::from_fn_with_state(self.clone(), authenticate))
            .with_state(self.clone())
            .merge(compatRouter(self.clone()));
        let router = match &self.config.webDirectory {
            Some(directory) => {
                api.fallback_service(webAssets(directory, &self.config.dashboardPeers)?)
            }
            None => api.fallback(notFound),
        };
        Ok(router
            .layer(middleware::from_fn(protocolVersion))
            .layer(middleware::from_fn_with_state(self.clone(), dashboardCors))
            .layer(middleware::from_fn(guard)))
    }
}

/// Serves the web directory, compressed for clients that accept it. A path
/// that names no asset answers with the same fault as an unknown API route,
/// whatever the method.
fn webAssets(directory: &Path, peers: &[String]) -> Result<Router> {
    let policy = staticPolicy(peers)?;
    let assets = tower_http::services::ServeDir::new(directory)
        .call_fallback_on_method_not_allowed(true)
        .fallback(any(notFound));
    Ok(Router::new()
        .fallback_service(assets)
        .layer(tower_http::compression::CompressionLayer::new())
        .layer(middleware::from_fn_with_state(policy, staticHeaders)))
}

/// Time allowed for open requests and event streams to finish after a stop signal.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Serves until `signal` resolves, then closes event streams, lets requests in
/// flight finish within `SHUTDOWN_GRACE`, and stops the Host last so those
/// requests still reach it.
pub async fn serve(
    service: Arc<Service>,
    listener: tokio::net::TcpListener,
    signal: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let streams = service.shutdown.clone();
    let signalled = CancellationToken::new();
    let draining = signalled.clone();
    let router = match service.router() {
        Ok(router) => router,
        Err(fault) => {
            service.stop().await;
            return Err(fault);
        }
    };
    let serving = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            signal.await;
            streams.cancel();
            draining.cancel();
        })
        .into_future();
    tokio::pin!(serving);
    let served = tokio::select! {
        served = &mut serving => served,
        // Connections still open after the grace period are dropped with the
        // process; the shutdown itself has succeeded.
        _ = signalled.cancelled() => tokio::time::timeout(SHUTDOWN_GRACE, &mut serving)
            .await
            .unwrap_or(Ok(())),
    };
    service.stop().await;
    served.map_err(|error| Fault::new("server.http", error.to_string()))
}

async fn verifyWeb(directory: &Path) -> Result<()> {
    let bytes = tokio::fs::read(directory.join("manifest.json"))
        .await
        .map_err(|_| Fault::new("web.manifest", "Web artifact has no manifest"))?;
    let manifest: Value = serde_json::from_slice(&bytes)
        .map_err(|_| Fault::new("web.manifest", "Web manifest is invalid"))?;
    if manifest["protocolVersion"] != CurrentProtocolVersion {
        return Err(Fault::new(
            "web.protocol",
            "Web artifact has incompatible protocol",
        ));
    }
    let files = manifest["files"]
        .as_object()
        .ok_or_else(|| Fault::new("web.manifest", "Web manifest has no files"))?;
    if !files.contains_key("index.html") {
        return Err(Fault::new("web.manifest", "Web artifact has no index"));
    }
    let root = directory
        .canonicalize()
        .map_err(|_| Fault::new("web.manifest", "Web directory is unavailable"))?;
    for (name, hash) in files {
        let path = root
            .join(name)
            .canonicalize()
            .map_err(|_| Fault::new("web.missing", "Web artifact file is missing"))?;
        if !path.starts_with(&root) {
            return Err(Fault::new(
                "web.path",
                "Web artifact path leaves its directory",
            ));
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|_| Fault::new("web.missing", "Web artifact file is missing"))?;
        if Some(digest(&bytes).as_str()) != hash.as_str() {
            return Err(Fault::new(
                "web.corrupt",
                "Web artifact checksum does not match",
            ));
        }
    }
    Ok(())
}

mod Http;
use Http::*;
