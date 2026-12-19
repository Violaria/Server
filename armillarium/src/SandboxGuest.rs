//! One private set of local ports per approved start. The hypervisor only
//! receives the socket paths. Pairing secrets never enter the VM inventory.
use crate::{DeviceEndpoint::Endpoint, Service};
use ArmillaryProtocol::{DevicePairingIssue, SandboxAssignment, SandboxIntent, ValidateDocument};
use ArmillaryServerCore::Caller;
use ArmillaryServerPorts::{
    Result,
    Sandboxes::{Boot, DevicePorts, Unconfirmed},
};
use std::{
    fs::Permissions,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::oneshot,
    time::{Instant, timeout_at},
};
use zeroize::{Zeroize, Zeroizing};

pub struct Pairing {
    pub Issuer: Caller,
    pub Target: DevicePairingIssue,
    /// Only the public pairing identifier goes to the operator.
    pub Delivered: oneshot::Sender<String>,
}

/// Issues the pairing of a sandbox guest, when it has one.
type IssuePairing = dyn Fn(&SandboxAssignment) -> Result<Option<Pairing>> + Send + Sync;

/// Only trusted startup code can supply the private socket directory and
/// pairing issuer. Neither endpoint is selectable in a management request.
pub(crate) enum Ports {
    Local {
        Root: std::path::PathBuf,
        Issue: Box<IssuePairing>,
    },
    /// Channels relayed by managers on other machines.
    Remote(Arc<crate::SandboxManagement::Remote>),
}

impl Service {
    pub fn AttachSandboxPorts(
        &self,
        Root: std::path::PathBuf,
        Issue: impl Fn(&SandboxAssignment) -> Result<Option<Pairing>> + Send + Sync + 'static,
    ) -> Result<()> {
        DevicePorts::Private(&Root)?;
        self.GuestPorts
            .set(Ports::Local {
                Root,
                Issue: Box::new(Issue),
            })
            .map_err(|_| Unconfirmed())
    }

    pub(crate) fn AttachRemotePorts(
        &self,
        Remote: Arc<crate::SandboxManagement::Remote>,
    ) -> Result<()> {
        self.GuestPorts
            .set(Ports::Remote(Remote))
            .map_err(|_| Unconfirmed())
    }

    pub(crate) async fn ListenForGuest(
        self: &Arc<Self>,
        Entry: &SandboxAssignment,
        Intent: &SandboxIntent,
    ) -> Result<()> {
        match self.GuestPorts.get().ok_or_else(Unconfirmed)? {
            Ports::Local { Root, Issue } => {
                let Guest = Guest::Bind(self.clone(), Root, Entry, Intent, Issue(Entry)?)?;
                // Guest::Run owns the listeners. Disconnect closes them and only a
                // fresh probe may mark the workspace ready.
                tokio::spawn(Guest.Run());
                Ok(())
            }
            Ports::Remote(Remote) => Remote.Listen(self, Entry, Intent).await,
        }
    }
}

pub struct Guest {
    Directory: tempfile::TempDir,
    Listeners: [UnixListener; 3],
    End: Instant,
    Service: Arc<Service>,
    Endpoint: Endpoint,
    Boot: Boot,
    Pairing: Option<Pairing>,
}

impl Guest {
    /// Called by trusted assembly before dispatch. A duplicate start may
    /// never displace a live listener or reuse a stale socket directory.
    pub fn Bind(
        Service: Arc<Service>,
        Root: &Path,
        Target: &SandboxAssignment,
        Intent: &SandboxIntent,
        Pairing: Option<Pairing>,
    ) -> Result<Self> {
        let Dir = DevicePorts::Directory(Root, Target, Intent)?;
        let End = Deadline(Intent)?;
        if let Some(Pair) = &Pairing
            && (Pair.Issuer.Owner() != Target.Identity.PrincipalId
                || Pair
                    .Target
                    .Rejoin
                    .as_ref()
                    .is_some_and(|Device| Device != &Target.Identity.DeviceId)
                || ValidateDocument("DevicePairingIssue", &serde_json::json!(&Pair.Target))
                    .is_err())
        {
            return Err(Unconfirmed());
        }
        let Config = Service
            .Config
            .DeviceEndpoint
            .as_ref()
            .ok_or_else(Unconfirmed)?;
        let Boot = Boot::Approved(Target, Intent)?;
        let Endpoint = Endpoint::New(&Service, Config)?.ForGuest(Boot.clone());
        let Directory = tempfile::Builder::new()
            .prefix(Dir.file_name().ok_or_else(Unconfirmed)?)
            .rand_bytes(0)
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in(Root)
            .map_err(|_| Unconfirmed())?;
        DevicePorts::Private(Directory.path())?;
        let [Pair, Requests, Calls] = DevicePorts::Names
            .map(|Name| UnixListener::bind(Directory.path().join(Name)).map_err(|_| Unconfirmed()));
        Ok(Self {
            Directory,
            Listeners: [Pair?, Requests?, Calls?],
            End,
            Service,
            Endpoint,
            Boot,
            Pairing,
        })
    }

    pub async fn Run(self) -> Result<()> {
        let Self {
            Directory,
            Listeners: [Pair, Requests, Calls],
            End,
            Service,
            Endpoint,
            Boot,
            Pairing,
        } = self;
        let Accept = async { tokio::try_join!(Accept(Pair), Accept(Requests), Accept(Calls)) };
        let (Stream, Requests, Calls) =
            timeout_at(End, Accept).await.map_err(|_| Unconfirmed())??;
        Directory.close().map_err(|_| Unconfirmed())?;
        let Deliver = async {
            if let Some(Pair) = Pairing {
                timeout_at(End, Deliver(Stream, &Service, Pair, End, &Boot))
                    .await
                    .map_err(|_| Unconfirmed())??;
            }
            Ok(())
        };
        let Serve = |Socket: UnixStream| async {
            timeout_at(End, Socket.readable())
                .await
                .map_err(|_| Unconfirmed())?
                .map_err(|_| Unconfirmed())?;
            // A connected hypervisor socket precedes the guest kernel and
            // node startup. Both handshakes share the approved boot deadline.
            Endpoint
                .Serve(Socket, End.saturating_duration_since(Instant::now()))
                .await
        };
        tokio::select! {
            _ = Service.Shutdown.cancelled() => Err(Unconfirmed()),
            Result = async {tokio::try_join!(Deliver, Serve(Requests), Serve(Calls))} => Result.map(|_| ()),
        }
    }
}

pub(crate) fn Deadline(Intent: &SandboxIntent) -> Result<Instant> {
    let Now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Unconfirmed())?;
    let Left = Duration::from_millis(Intent.ApprovalExpiresAtUnixMs)
        .checked_sub(Now)
        .filter(|Value| !Value.is_zero())
        .ok_or_else(Unconfirmed)?;
    Ok(Instant::now() + Left.min(Duration::from_secs(60)))
}

async fn Accept(Listener: UnixListener) -> Result<UnixStream> {
    let (Stream, _) = Listener.accept().await.map_err(|_| Unconfirmed())?;
    let Peer = Stream.peer_cred().map_err(|_| Unconfirmed())?;
    use std::os::unix::fs::MetadataExt;
    if Peer.uid()
        != std::fs::metadata("/proc/self")
            .map_err(|_| Unconfirmed())?
            .uid()
    {
        return Err(Unconfirmed());
    }
    Ok(Stream)
}

pub(crate) async fn Deliver(
    mut Stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    Service: &Service,
    Pair: Pairing,
    End: Instant,
    Boot: &Boot,
) -> Result<()> {
    let mut Expected = serde_json::to_vec(&Pair.Target).map_err(|_| Unconfirmed())?;
    Expected.push(b'\n');
    let mut Bytes = vec![0; Expected.len()];
    Stream
        .read_exact(&mut Bytes)
        .await
        .map_err(|_| Unconfirmed())?;
    if Bytes != Expected || Pair.Delivered.is_closed() {
        return Err(Unconfirmed());
    }
    let Config = Service
        .Config
        .DeviceEndpoint
        .as_ref()
        .ok_or_else(Unconfirmed)?;
    let Seconds = End
        .saturating_duration_since(Instant::now())
        .as_secs()
        .min(Config.PairingSeconds);
    if Seconds == 0 {
        return Err(Unconfirmed());
    }
    let mut Grant = Service
        .Workspace
        .IssuePairingFor(&Pair.Issuer, Pair.Target, Seconds, Some(Boot))
        .await?;
    let Data = serde_json::to_vec(&Grant);
    Grant.Credential.zeroize();
    let mut Data = Zeroizing::new(Data.map_err(|_| Unconfirmed())?);
    Data.push(b'\n');
    if Stream.write_all(&Data).await.is_err() {
        Service
            .Workspace
            .RevokeDevicePairing(&Pair.Issuer, Grant.PairingId)
            .await?;
        return Err(Unconfirmed());
    }
    Pair.Delivered
        .send(Grant.PairingId)
        .map_err(|_| Unconfirmed())
}
