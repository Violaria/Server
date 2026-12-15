use super::*;
use SandboxManagerCommand as Command;
use SandboxManagerReply as Reply;
use tokio_rustls::rustls::pki_types::ServerName;

pub(super) async fn Read<T: DeserializeOwned + Serialize>(
    Stream: &mut (impl AsyncRead + Unpin),
    Name: &str,
) -> Result<T> {
    let Size = Stream.read_u32().await.map_err(|_| Unavailable())? as usize;
    if Size == 0 || Size > LimitSandboxManagerFrameBytes as usize {
        return Err(Invalid());
    }
    let mut Bytes = vec![0; Size];
    Stream
        .read_exact(&mut Bytes)
        .await
        .map_err(|_| Unavailable())?;
    Decode(Name, &Bytes)
}
pub(super) async fn Write<T: Serialize>(
    Stream: &mut (impl AsyncWrite + Unpin),
    Value: &T,
) -> Result<()> {
    let Bytes = Encode(Value)?;
    Stream
        .write_u32(Bytes.len() as u32)
        .await
        .map_err(|_| Unavailable())?;
    Stream.write_all(&Bytes).await.map_err(|_| Unavailable())?;
    Stream.flush().await.map_err(|_| Unavailable())
}

type Accepted = tokio_rustls::server::TlsStream<TcpStream>;

async fn Answer(mut Stream: Accepted, Manager: &Manager) -> Result<()> {
    let Request: SandboxManagerRequest = Read(&mut Stream, "SandboxManagerRequest").await?;
    let Response = match Manager.Answer(Request).await {
        Ok(Reply) => Reply,
        Err(Error) => Reply::Refused(SandboxRefusal {
            Kind: "Refused".into(),
            Code: Error.Code,
        }),
    };
    Write(&mut Stream, &Response).await?;
    Stream.shutdown().await.map_err(|_| Unavailable())
}

/// After the request frame the stream belongs to the guest port; it is no
/// longer bound by the request deadline.
#[cfg(target_os = "linux")]
async fn Relay(mut Stream: Accepted, Manager: &Manager) -> Result<()> {
    let Request: SandboxRelayRequest = Read(&mut Stream, "SandboxRelayRequest").await?;
    match Manager.Attach(&Request).await {
        Ok(Ports) => {
            Write(
                &mut Stream,
                &SandboxRelayReply::Ready(SandboxRelayReady {
                    Kind: "Ready".into(),
                }),
            )
            .await?;
            Ports.Offer(&Request.Port, Stream);
            Ok(())
        }
        Err(Error) => {
            Write(
                &mut Stream,
                &SandboxRelayReply::Refused(SandboxRefusal {
                    Kind: "Refused".into(),
                    Code: Error.Code,
                }),
            )
            .await?;
            Stream.shutdown().await.map_err(|_| Unavailable())
        }
    }
}

async fn Handle(
    Socket: TcpStream,
    Acceptor: TlsAcceptor,
    Pin: &str,
    Manager: &Manager,
    Relays: &tokio::sync::Semaphore,
) -> Result<()> {
    let Stream = Acceptor.accept(Socket).await.map_err(|_| Unavailable())?;
    let Alpn = Stream.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
    match Alpn.as_deref() {
        Some(Certificates::Protocol) => {
            Certificates::Verify(Stream.get_ref().1, Pin, Certificates::Protocol)?;
            Answer(Stream, Manager).await
        }
        #[cfg(target_os = "linux")]
        Some(Certificates::RelayProtocol) => {
            Certificates::Verify(Stream.get_ref().1, Pin, Certificates::RelayProtocol)?;
            // A relay holds its permit only while it is admitted.
            let _Permit = Relays
                .try_acquire()
                .map_err(|_| Fault::New("Sandbox.Capacity", "Relay connection limit reached"))?;
            Relay(Stream, Manager).await
        }
        _ => Err(Unavailable()),
    }
}

pub async fn Serve(
    Listener: TcpListener,
    Credentials: Credentials,
    Manager: Arc<Manager>,
) -> Result<()> {
    let Acceptor = Credentials.Acceptor()?;
    let Permits = Arc::new(tokio::sync::Semaphore::new(
        LimitSandboxManagerConnections as usize,
    ));
    let Relays = Arc::new(tokio::sync::Semaphore::new(
        LimitSandboxRelayConnections as usize,
    ));
    loop {
        let Permit = Permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Unavailable())?;
        let (Socket, _) = Listener.accept().await.map_err(|_| Unavailable())?;
        let Manager = Manager.clone();
        let Acceptor = Acceptor.clone();
        let Relays = Relays.clone();
        let Pin = Credentials.PeerSha256.clone();
        let End = Instant::now() + Timeout;
        tokio::spawn(async move {
            let _Permit = Permit;
            // A malformed connection is isolated. Never log certificates or request bodies.
            if !matches!(
                tokio::time::timeout_at(End, Handle(Socket, Acceptor, &Pin, &Manager, &Relays))
                    .await,
                Ok(Ok(()))
            ) {
                eprintln!("Sandbox.ConnectionClosed");
            }
        });
    }
}

pub struct Client {
    Address: SocketAddr,
    Name: ServerName<'static>,
    ManagerId: String,
    Connector: TlsConnector,
    Pin: String,
    Budget: Duration,
}

impl Client {
    pub fn New(
        Address: SocketAddr,
        Name: String,
        ManagerId: String,
        Credentials: Credentials,
        Budget: Duration,
    ) -> Result<Self> {
        if Budget.as_millis() == 0 || Budget > Timeout {
            return Err(Invalid());
        }
        Ok(Self {
            Address,
            Name: ServerName::try_from(Name).map_err(|_| Invalid())?,
            ManagerId,
            Connector: Credentials.Connector(Certificates::Protocol)?,
            Pin: Credentials.PeerSha256,
            Budget,
        })
    }
    async fn Send(&self, Command: Command) -> Result<Reply> {
        let End = Instant::now() + self.Budget;
        let Request = SandboxManagerRequest {
            ManagerId: self.ManagerId.clone(),
            ExpiresAtUnixMs: Now()? + self.Budget.as_millis() as u64,
            Command,
        };
        ValidateDocument("SandboxManagerRequest", &serde_json::json!(Request))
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
            Certificates::Verify(Stream.get_ref().1, &self.Pin, Certificates::Protocol)?;
            if Instant::now() >= End {
                return Err(Expired());
            }
            Write(&mut Stream, &Request).await?;
            match Read(&mut Stream, "SandboxManagerReply").await? {
                Reply::Refused(Reply) => Err(Fault::New(
                    &Reply.Code,
                    "Sandbox manager refused the request",
                )),
                Other => Ok(Other),
            }
        })
        .await
        .map_err(|_| Expired())?
    }
}

#[async_trait]
impl Inventory for Client {
    async fn Inspect(&self, ManagerId: &str, InstanceId: &str) -> Result<SandboxInspected> {
        if ManagerId != self.ManagerId {
            return Err(Absent());
        }
        match self
            .Send(Command::Inspect(SandboxInspect {
                Kind: "Inspect".into(),
                InstanceId: InstanceId.into(),
            }))
            .await?
        {
            Reply::Inspected(Reply)
                if Reply.Identity.InstanceId == InstanceId
                    && Reply.Identity.ManagerId == ManagerId =>
            {
                Ok(Reply)
            }
            _ => Err(Invalid()),
        }
    }
}

#[async_trait]
impl Control for Client {
    async fn List(&self) -> Result<Vec<SandboxIdentity>> {
        match self
            .Send(Command::List(SandboxListInventory {
                Kind: "List".into(),
            }))
            .await?
        {
            Reply::Listed(Reply)
                if Reply
                    .Items
                    .iter()
                    .all(|Item| Item.ManagerId == self.ManagerId) =>
            {
                Ok(Reply.Items)
            }
            _ => Err(Invalid()),
        }
    }
    async fn Dispatch(&self, Intent: &SandboxIntent) -> Result<SandboxReceipt> {
        match self
            .Send(Command::Dispatch(SandboxDispatch {
                Kind: "Dispatch".into(),
                Intent: Intent.clone(),
            }))
            .await?
        {
            Reply::Recorded(Reply) if &Reply.Receipt.Intent == Intent => Ok(Reply.Receipt),
            _ => Err(Invalid()),
        }
    }
    async fn Receipt(&self, OperationId: &str) -> Result<SandboxReceipt> {
        match self
            .Send(Command::GetReceipt(SandboxGetReceipt {
                Kind: "GetReceipt".into(),
                OperationId: OperationId.into(),
            }))
            .await?
        {
            Reply::Recorded(Reply) if Reply.Receipt.Intent.Operation.Id == OperationId => {
                Ok(Reply.Receipt)
            }
            _ => Err(Invalid()),
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[tokio::test]
    async fn LengthIsCheckedBeforeReadingTheBody() {
        let Prefix = ((LimitSandboxManagerFrameBytes + 1) as u32).to_be_bytes();
        let Error = Read::<SandboxManagerRequest>(&mut Prefix.as_slice(), "SandboxManagerRequest")
            .await
            .unwrap_err();
        assert_eq!(Error.Code, "Sandbox.Invalid");
    }
    #[test]
    fn AmbiguousFieldsAndInvalidClocksAreNotAccepted() {
        let Data=br#"{"ManagerId":"ignored","ManagerId":"manager","ExpiresAtUnixMs":900000,"Command":{"Kind":"List"}}"#;
        assert!(Decode::<SandboxManagerRequest>("SandboxManagerRequest", Data).is_err());
        assert!(Deadline(Now().unwrap() - 1).is_err());
        assert!(Deadline(Now().unwrap() + LimitSandboxManagerRequestMilliseconds + 10000).is_err());
    }
}
