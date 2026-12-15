//! One pairing table per Host. Both callers keep ownership of their
//! connection lifetime, even after the second stream is handed to the first.
use super::*;
use std::sync::Mutex as Table;
use tokio::{io::AsyncWriteExt, sync::oneshot};

const Heartbeat: Duration = Duration::from_secs(20);
const BridgeWait: Duration = Duration::from_secs(15);

pub trait BridgeIo:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + std::marker::Send
{
}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + std::marker::Send> BridgeIo for T {}
pub type BridgeStream = Box<dyn BridgeIo>;

#[derive(Clone)]
pub struct BridgeSide {
    Id: String,
    Device: String,
    Caller: Caller,
    Source: bool,
}
struct Peer {
    Stream: BridgeStream,
    Side: BridgeSide,
    Finished: oneshot::Sender<()>,
}
struct Waiting {
    Source: bool,
    Turn: Arc<()>,
    Give: oneshot::Sender<Peer>,
}
#[derive(Default)]
pub(crate) struct Bridges(Table<BTreeMap<String, Waiting>>);

struct Registration<'a> {
    Pool: &'a Bridges,
    Id: &'a str,
    Turn: Arc<()>,
}
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let mut Held = ArmillaryServerPorts::RecoverLock(&self.Pool.0);
        if Held
            .get(self.Id)
            .is_some_and(|Entry| Arc::ptr_eq(&Entry.Turn, &self.Turn))
        {
            Held.remove(self.Id);
        }
    }
}

impl WorkspaceService {
    pub async fn PrepareBridge(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
    ) -> Result<BridgeSide> {
        let Transfer = self.DeviceTransfer(Caller, Device, Id).await?;
        if Transfer.Mode == TransferMode::Relay {
            return Err(Ended());
        }
        self.Folders.Heard(Device);
        Ok(BridgeSide {
            Id: Id.into(),
            Device: Device.into(),
            Caller: Caller.clone(),
            Source: Transfer.SourceDevice == Device,
        })
    }

    async fn CurrentSide(&self, Side: &BridgeSide) -> Result<()> {
        if let Caller::Principal {
            KeyId: Some(Key), ..
        } = &Side.Caller
        {
            let (Current, _) = self.Identity.KeyCaller(Key).await?;
            Current.RequireScope(&Scope::DevicesConnect)?;
        }
        let Transfer = self
            .DeviceTransfer(&Side.Caller, &Side.Device, &Side.Id)
            .await?;
        if Transfer.Mode == TransferMode::Relay
            || Side.Source != (Transfer.SourceDevice == Side.Device)
        {
            return Err(Ended());
        }
        Ok(())
    }

    pub async fn Bridge(&self, Side: BridgeSide, Stream: BridgeStream) {
        let Watch = async {
            loop {
                tokio::time::sleep(Poll).await;
                if self.CurrentSide(&Side).await.is_err() {
                    return;
                }
            }
        };
        tokio::select! {
            _=self.Shutdown.cancelled()=>{},
            _=Watch=>{},
            _=self.Meet(&Side,Stream)=>{},
        }
    }

    async fn Meet(&self, Side: &BridgeSide, mut Stream: BridgeStream) {
        let (Give, mut Taken) = oneshot::channel();
        let Turn = Arc::new(());
        let Joined = 'join: {
            let mut Held = ArmillaryServerPorts::RecoverLock(&self.Bridges.0);
            if let Some(Other) = Held.remove(&Side.Id)
                && Other.Source != Side.Source
            {
                let (Finished, Done) = oneshot::channel();
                let Peer = Peer {
                    Stream,
                    Side: Side.clone(),
                    Finished,
                };
                match Other.Give.send(Peer) {
                    Ok(()) => break 'join Err(Done),
                    Err(Back) => Stream = Back.Stream,
                }
            }
            Held.insert(
                Side.Id.clone(),
                Waiting {
                    Source: Side.Source,
                    Turn: Turn.clone(),
                    Give,
                },
            );
            Ok((
                Registration {
                    Pool: &self.Bridges,
                    Id: &Side.Id,
                    Turn,
                },
                Stream,
            ))
        };
        let (Joined, mut Stream) = match Joined {
            Ok(Pending) => Pending,
            Err(Done) => {
                let _ = Done.await;
                return;
            }
        };
        let Deadline = tokio::time::Instant::now() + BridgeWait;
        let mut Peer = loop {
            tokio::select! {
                Came=&mut Taken=>match Came{Ok(Other)=>break Other,Err(_)=>return},
                _=tokio::time::sleep_until(Deadline),if !Side.Source=>return,
                _=tokio::time::sleep(Heartbeat)=>{
                    if Stream.write_all(b".").await.is_err() || Stream.flush().await.is_err(){return;}
                }
            }
        };
        drop(Joined);
        let Copy = async {
            if self.CurrentSide(Side).await.is_err()
                || self.CurrentSide(&Peer.Side).await.is_err()
                || self.Store.BridgeTransfer(&Side.Id).await.is_err()
                || Stream.write_all(b"!").await.is_err()
                || Peer.Stream.write_all(b"!").await.is_err()
                || Stream.flush().await.is_err()
                || Peer.Stream.flush().await.is_err()
            {
                return;
            }
            if tokio::io::copy_bidirectional(&mut Stream, &mut Peer.Stream)
                .await
                .is_err()
            {
                eprintln!("Sandbox bridge failed");
            }
        };
        tokio::select! {
            biased;
            _=Peer.Finished.closed()=>{},
            _=Copy=>{},
        }
    }
}
