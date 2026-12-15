//! The Host assigns a private local connector to exactly one principal.
//! It never accepts an owner, machine capabilities or a device credential from it.
use super::*;
use ArmillaryProtocol::Mobile::{
    Answer, Capacity, Command, Decode, Encode, Event, MaxFrame, TimeoutSeconds,
};
use ArmillaryServerPorts::MobileCall;
use ArmillaryStore::Store;
use std::{
    io,
    os::unix::fs::{FileTypeExt, MetadataExt},
    task::Poll,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    sync::oneshot,
    time::{Instant, sleep, sleep_until, timeout},
};

const Retry: Duration = Duration::from_secs(3);
const Silence: Duration = Duration::from_secs(TimeoutSeconds);

pub async fn Run(Service: &Service) {
    let Loops = Service
        .Config
        .PhoneConnectors
        .iter()
        .map(|(Node, Config)| async move {
            let mut Lost = false;
            loop {
                if let Err(Error) = Session(&Service.Store, Node, Config, &mut Lost).await
                    && !Lost
                {
                    eprintln!("Phone.Offline ({})", Error.kind());
                    Lost = true;
                }
                sleep(Retry).await;
            }
        });
    futures_util::future::join_all(Loops).await;
    std::future::pending::<()>().await;
}

fn Invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
type Pending = BTreeMap<u64, oneshot::Sender<Answer>>;

async fn Cancelled(Calls: &mut Pending) -> u64 {
    std::future::poll_fn(|Context| {
        for (Sequence, Reply) in Calls.iter_mut() {
            if Reply.poll_closed(Context).is_ready() {
                return Poll::Ready(*Sequence);
            }
        }
        Poll::Pending
    })
    .await
}

async fn Session(
    Store: &Store,
    Node: &str,
    Config: &ServerConfiguration::PhoneConnector,
    Lost: &mut bool,
) -> io::Result<()> {
    let Uid = rustix::process::geteuid().as_raw();
    let Parent = tokio::fs::metadata(Config.Socket.parent().ok_or_else(Invalid)?).await?;
    let Socket = tokio::fs::symlink_metadata(&Config.Socket).await?;
    if Parent.uid() != Uid
        || Parent.mode() & 0o077 != 0
        || !Socket.file_type().is_socket()
        || Socket.uid() != Uid
        || Socket.mode() & 0o077 != 0
    {
        return Err(Invalid());
    }
    let Stream = timeout(Retry, UnixStream::connect(&Config.Socket)).await??;
    if Stream.peer_cred()?.uid() != Uid {
        return Err(Invalid());
    }
    let (Read, mut Write) = Stream.into_split();
    let mut Reader = BufReader::new(Read);
    let mut Frame = Vec::new();
    let (Calls, mut Requests) = mpsc::channel::<MobileCall>(Capacity);
    let mut Pending = Pending::new();
    let mut Sequence = 0;
    let mut Lease: Option<ArmillaryStore::Phones::Connection> = None;
    let mut Deadline = Instant::now() + Silence;
    loop {
        let mut Input = (&mut Reader).take(MaxFrame - Frame.len() as u64);
        let Command = tokio::select! {
            Count=Input.read_until(b'\n',&mut Frame)=>{
                if Count?==0{return Err(io::ErrorKind::UnexpectedEof.into());}
                let Event=Decode(&Frame)?;
                Frame.clear();
                match Event {
                    Event::Inventory{Node:Remote,Reports} if Remote==Node=>{
                        if let Some(Link)=&Lease {
                            Link.Update(Reports).map_err(|_|Invalid())?;
                        }else{
                            Lease=Some(Store.ConnectMobile(&Config.Principal,Node,&Config.Name,Calls.clone(),Reports).map_err(|_|Invalid())?);
                        }
                        *Lost=false;
                        Deadline=Instant::now()+Silence;
                    }
                    Event::Reply{Sequence,Answer} if Lease.is_some() && Answer.Fault.is_some()!=Answer.Result.is_some()=>{
                        if let Some(Reply)=Pending.remove(&Sequence) {
                            // The requester can disappear before cancellation reaches the socket.
                            let _=Reply.send(Answer);
                        }
                    }
                    _=>return Err(Invalid()),
                }
                continue;
            }
            _=sleep_until(Deadline)=>return Err(io::ErrorKind::TimedOut.into()),
            Some(Call)=Requests.recv(), if Pending.len()<Capacity=>{
                if Call.Reply.is_closed(){continue;}
                Sequence+=1;
                Pending.insert(Sequence,Call.Reply);
                Command::Dispatch{Sequence,Request:Call.Request}
            }
            Sequence=Cancelled(&mut Pending)=>{
                Pending.remove(&Sequence);
                Command::Cancel{Sequence}
            }
        };
        timeout(Retry, Write.write_all(&Encode(&Command)?)).await??;
    }
}
