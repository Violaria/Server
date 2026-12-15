//! Guest device channels for a Host on another machine. The manager owns the
//! sockets the hypervisor connects to and forwards bytes unchanged: the
//! device TLS inside runs between the guest node and the Host.
use super::*;
use ArmillaryServerPorts::Sandboxes::DevicePorts;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use tokio::{net::UnixListener, sync::watch, task::JoinHandle};
use tokio_rustls::rustls::pki_types::ServerName;

type HostStream = tokio_rustls::server::TlsStream<TcpStream>;

/// One waiting Host connection per port. A newer attachment replaces it.
struct Slot {
    Waiting: std::sync::Mutex<Option<HostStream>>,
    Arrivals: watch::Sender<u64>,
}

impl Slot {
    fn Offer(&self, Host: HostStream) {
        if let Ok(mut Waiting) = self.Waiting.lock() {
            *Waiting = Some(Host);
        }
        self.Arrivals
            .send_modify(|Count| *Count = Count.wrapping_add(1));
    }
    async fn Take(&self, Seen: &mut watch::Receiver<u64>) -> Option<HostStream> {
        loop {
            Seen.borrow_and_update();
            if let Some(Host) = self.Waiting.lock().ok()?.take() {
                return Some(Host);
            }
            Seen.changed().await.ok()?;
        }
    }
}

/// The three listeners of one approved start, removed with their directory.
pub(super) struct Ports {
    Binding: String,
    Directory: PathBuf,
    Slots: [Arc<Slot>; 3],
    Tasks: Vec<JoinHandle<()>>,
}

impl Ports {
    pub(super) fn Offer(&self, Port: &SandboxRelayPort, Host: HostStream) {
        let Index = match Port {
            SandboxRelayPort::Pair => 0,
            SandboxRelayPort::Requests => 1,
            SandboxRelayPort::Calls => 2,
        };
        self.Slots[Index].Offer(Host);
    }
}

impl Drop for Ports {
    fn drop(&mut self) {
        for Task in &self.Tasks {
            Task.abort();
        }
        let _ = std::fs::remove_dir_all(&self.Directory);
    }
}

pub(super) struct Relays {
    Root: PathBuf,
    Active: std::sync::Mutex<BTreeMap<String, Arc<Ports>>>,
}

fn Owner() -> Result<u32> {
    Ok(std::fs::metadata("/proc/self")
        .map_err(|_| Unavailable())?
        .uid())
}

impl Relays {
    /// Directories left by an earlier process belong to guests that ended with it.
    pub(super) fn New(Root: PathBuf) -> Result<Self> {
        DevicePorts::Private(&Root).map_err(|_| Invalid())?;
        for Entry in Root.read_dir().map_err(|_| Invalid())? {
            let Path = Entry.map_err(|_| Invalid())?.path();
            let Meta = Path.symlink_metadata().map_err(|_| Invalid())?;
            if !Meta.is_dir() || Meta.uid() != Owner()? {
                return Err(Invalid());
            }
            std::fs::remove_dir_all(&Path).map_err(|_| Invalid())?;
        }
        Ok(Self {
            Root,
            Active: Default::default(),
        })
    }

    /// The listeners exist before the hypervisor starts, and stay for the
    /// life of the guest so that a Host can attach again.
    pub(super) fn Ensure(
        &self,
        Target: &SandboxAssignment,
        Intent: &SandboxIntent,
    ) -> Result<Arc<Ports>> {
        let Directory =
            DevicePorts::Directory(&self.Root, Target, Intent).map_err(|_| Invalid())?;
        let Binding = Directory
            .file_name()
            .and_then(|Name| Name.to_str())
            .ok_or_else(Invalid)?
            .to_owned();
        let mut Active = self.Active.lock().map_err(|_| Unavailable())?;
        if let Some(Existing) = Active.get(&Intent.InstanceId)
            && Existing.Binding == Binding
        {
            return Ok(Existing.clone());
        }
        Active.remove(&Intent.InstanceId);
        if Directory.symlink_metadata().is_ok() {
            std::fs::remove_dir_all(&Directory).map_err(|_| Invalid())?;
        }
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&Directory)
            .map_err(|_| Unavailable())?;
        let mut Slots = Vec::new();
        let mut Tasks = Vec::new();
        for Name in DevicePorts::Names {
            let Listener = UnixListener::bind(Directory.join(Name)).map_err(|_| Unavailable())?;
            let (Arrivals, Seen) = watch::channel(0);
            let Slot = Arc::new(Slot {
                Waiting: std::sync::Mutex::new(None),
                Arrivals,
            });
            Tasks.push(tokio::spawn(Forward(Listener, Slot.clone(), Seen)));
            Slots.push(Slot);
        }
        let Ports = Arc::new(Ports {
            Binding,
            Directory,
            Slots: Slots.try_into().map_err(|_| Invalid())?,
            Tasks,
        });
        Active.insert(Intent.InstanceId.clone(), Ports.clone());
        Ok(Ports)
    }

    pub(super) fn Close(&self, InstanceId: &str) {
        if let Ok(mut Active) = self.Active.lock() {
            Active.remove(InstanceId);
        }
    }
}

/// Each hypervisor connection is joined to one Host connection. When either
/// ends, both close: the guest sees its port hang up and starts a new
/// handshake on the next connection the hypervisor opens.
async fn Forward(Listener: UnixListener, Slot: Arc<Slot>, mut Seen: watch::Receiver<u64>) {
    let Ok(Own) = Owner() else {
        return;
    };
    loop {
        let Ok((Guest, _)) = Listener.accept().await else {
            return;
        };
        if !Guest.peer_cred().is_ok_and(|Peer| Peer.uid() == Own) {
            continue;
        }
        let Some(Host) = Slot.Take(&mut Seen).await else {
            return;
        };
        let (mut GuestRead, mut GuestWrite) = Guest.into_split();
        let (mut HostRead, mut HostWrite) = tokio::io::split(Host);
        tokio::select! {
            _ = tokio::io::copy(&mut GuestRead, &mut HostWrite) => {}
            _ = tokio::io::copy(&mut HostRead, &mut GuestWrite) => {}
            _ = Seen.changed() => {}
        }
    }
}

/// The Host side of a relay: one connection per guest port.
pub struct RelayClient {
    Address: SocketAddr,
    Name: ServerName<'static>,
    ManagerId: String,
    Connector: TlsConnector,
    Pin: String,
}

pub type Channel = tokio_rustls::client::TlsStream<TcpStream>;

impl RelayClient {
    pub fn New(
        Address: SocketAddr,
        Name: String,
        ManagerId: String,
        Credentials: Credentials,
    ) -> Result<Self> {
        Ok(Self {
            Address,
            Name: ServerName::try_from(Name).map_err(|_| Invalid())?,
            ManagerId,
            Connector: Credentials.Connector(Certificates::RelayProtocol)?,
            Pin: Credentials.PeerSha256,
        })
    }

    pub fn ManagerId(&self) -> &str {
        &self.ManagerId
    }

    /// Answers once the manager listens for the guest on `Port`. The stream
    /// then carries the guest's bytes until either side closes it.
    pub async fn Attach(&self, Intent: &SandboxIntent, Port: SandboxRelayPort) -> Result<Channel> {
        let End = Instant::now() + Timeout;
        let Request = SandboxRelayRequest {
            ManagerId: self.ManagerId.clone(),
            ExpiresAtUnixMs: Now()? + LimitSandboxManagerRequestMilliseconds,
            Intent: Intent.clone(),
            Port,
        };
        ValidateDocument("SandboxRelayRequest", &serde_json::json!(Request))
            .map_err(|_| Invalid())?;
        tokio::time::timeout_at(End, async {
            let Socket = TcpStream::connect(self.Address)
                .await
                .map_err(|_| Unavailable())?;
            let mut Stream = self
                .Connector
                .connect(self.Name.clone(), Socket)
                .await
                .map_err(|_| Unavailable())?;
            Certificates::Verify(Stream.get_ref().1, &self.Pin, Certificates::RelayProtocol)?;
            Transport::Write(&mut Stream, &Request).await?;
            match Transport::Read(&mut Stream, "SandboxRelayReply").await? {
                SandboxRelayReply::Ready(_) => Ok(Stream),
                SandboxRelayReply::Refused(Reply) => {
                    Err(Fault::New(&Reply.Code, "Sandbox manager refused the relay"))
                }
            }
        })
        .await
        .map_err(|_| Expired())?
    }
}
