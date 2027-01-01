//! Realtime voice connections of a Session. The pipeline transcribes each
//! utterance, answers it with a Run of the Session and reads the reply aloud
//! sentence by sentence; a provider realtime model serves the whole connection
//! as one capability call and its turns are recorded in the Session.
use crate::CapabilityRouting::CapabilityInvocation;
use crate::*;
use ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority;
use ArmillaryServerPorts::Realtime::{Inbound, Link, Outbound};
use ArmillaryServerPorts::StableJson;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

mod Detector;
use Detector::{Detector as Utterances, Sentences, Signal};

/// Reply audio the client may still be about to play when it reports.
const PlaybackLag: u64 = 300;

/// What the connection receives from the client.
pub enum VoiceInbound {
    Frame(Box<VoiceClientFrame>),
    /// Microphone audio: signed 16-bit little-endian mono PCM.
    Audio(Vec<u8>),
}

/// What the connection sends to the client.
pub enum VoiceOutbound {
    Frame(Box<VoiceHostFrame>),
    /// Reply audio: signed 16-bit little-endian mono PCM at `Rate`.
    Audio {
        Turn: u64,
        Rate: u32,
        Pcm: Vec<u8>,
    },
}

/// A text field, or nothing when it is absent.
fn Words(Value: &Value) -> &str {
    match Value.as_str() {
        Some(Text) => Text,
        None => "",
    }
}

fn Frame(Type: VoiceHostFrameType) -> VoiceHostFrame {
    VoiceHostFrame {
        Type,
        Turn: None,
        Text: None,
        Speaking: None,
        RunId: None,
        SampleRate: None,
        HeardMilliseconds: None,
        Error: None,
    }
}

/// What every call of one connection shares.
struct Connection {
    Host: Arc<ServerCore>,
    Caller: Caller,
    Session: String,
    Name: String,
    Context: SessionContext,
    Outbound: mpsc::Sender<VoiceOutbound>,
}

impl Connection {
    async fn Tell(&self, Message: VoiceOutbound) {
        if self.Outbound.send(Message).await.is_err() {
            eprintln!("Voice connection closed");
        }
    }
    async fn Fail(&self, Error: &Fault) {
        let mut Failed = Frame(VoiceHostFrameType::Failed);
        Failed.Error = Some(Error.ErrorInfo(&self.Name));
        self.Tell(VoiceOutbound::Frame(Box::new(Failed))).await;
    }
    /// Calls a binding for this connection; `Step` names the call within it.
    async fn Call(
        &self,
        Target: &ResolvedCapability,
        Step: &str,
        Input: &Value,
        Cancel: &CancellationToken,
    ) -> Result<ArmillaryServerPorts::CapabilityOutput> {
        let Operation = StableJson::Digest(&json!([
            "Voice",
            self.Caller.PrincipalId(),
            self.Session,
            self.Name,
            Step
        ]));
        let Authority = DispatchAuthority {
            Owner: GatewayCallOwner::Host(GatewayHostOwner {
                SessionId: Some(self.Session.clone()),
                Kind: "Host".into(),
                OperationId: Operation.clone(),
            }),
            Fence: None,
        };
        self.Host
            .Gateway
            .Capabilities
            .CallGoverned(
                CapabilityInvocation {
                    Context: Some(&self.Context),
                    Authority: &Authority,
                    Consumer: "Host.Capability",
                    Operation: &Operation,
                    Fingerprint: None,
                },
                Target,
                Input,
                Cancel,
            )
            .await
    }
}

/// The bindings of a pipeline connection.
struct Pipeline {
    Transcribe: ResolvedCapability,
    Synthesize: ResolvedCapability,
    Convert: Option<ResolvedCapability>,
    Language: Option<String>,
}

/// The reply being spoken: its Run, the sentences sent and how long each plays.
struct Reply {
    Turn: u64,
    Run: Option<String>,
    Spoken: Vec<(String, u64)>,
    Sent: u64,
    Played: u64,
    Cancel: CancellationToken,
}

impl Reply {
    fn Playing(&self) -> bool {
        self.Sent > self.Played + PlaybackLag
    }
    /// The sentences the user heard, the last one in part.
    fn Heard(&self) -> String {
        let mut Heard = String::new();
        let mut Start = 0;
        for (Sentence, Length) in &self.Spoken {
            if self.Played >= Start + Length {
                Heard.push_str(Sentence);
            } else if self.Played > Start {
                let Characters = Sentence.chars().count() as u64;
                let Kept = Characters * (self.Played - Start) / Length.max(&1);
                Heard.extend(Sentence.chars().take(Kept as usize));
            }
            Start += Length;
        }
        Heard
    }
}

/// What a turn's tasks report to the connection.
enum Progress {
    Run {
        Turn: u64,
        Run: String,
    },
    Spoken {
        Turn: u64,
        Sentence: String,
        Milliseconds: u64,
    },
}

impl ServerCore {
    /// The Session a caller may open a voice connection to.
    pub async fn VoiceSession(&self, Caller: &Caller, Session: &str) -> Result<SessionView> {
        Caller.RequireScope(&Scope::SessionsWrite)?;
        Caller.RequireScope(&Scope::SessionsRead)?;
        Caller.RequireScope(&Scope::GatewayRead)?;
        self.Identity.Reach(Caller, Session).await?;
        let Owner = self.Store.Session(Session).await?;
        if Owner.State != SessionState::Active {
            return Err(Fault::New(
                "Session.NotActive",
                "An active Session is required",
            ));
        }
        Ok(Owner)
    }
    /// Serves one voice connection until the client stops or closes it.
    pub async fn Voice(
        self: &Arc<Self>,
        Caller: &Caller,
        Session: &str,
        Settings: VoiceSettings,
        Inbound: mpsc::Receiver<VoiceInbound>,
        Outbound: mpsc::Sender<VoiceOutbound>,
    ) -> Result<()> {
        let Owner = self.VoiceSession(Caller, Session).await?;
        let Bind = |Reference: &Option<VersionRef>| {
            let Reference = Reference.clone();
            let Configuration = self.Configuration.clone();
            async move {
                match Reference {
                    Some(Reference) => Configuration
                        .ExactCapabilityBinding(&Reference)
                        .await
                        .map(Some),
                    None => Ok(None),
                }
            }
        };
        let Connection = Connection {
            Host: self.clone(),
            Caller: Caller.clone(),
            Session: Session.into(),
            Name: Id(),
            Context: SessionContext {
                ModelTools: Default::default(),
                GatewaySelection: None,
                ModelControls: None,
                SessionId: Session.into(),
                RunId: String::new(),
                WorkspaceId: Owner.WorkspaceId,
                WorktreeId: Owner.Worktree.map(|W| W.Id),
                Snapshot: self.Store.SessionSnapshot(Session).await?,
                Control: Arc::new(Control::default()),
            },
            Outbound,
        };
        // The connection keeps an anonymous Session attached while it is open.
        let _Attachment = self.Sessions.Attach(Session);
        match Settings.Mode {
            VoiceMode::Pipeline => {
                let Required = |Target: Option<ResolvedCapability>| {
                    Target.ok_or_else(|| {
                        Fault::New("Voice.Settings", "The pipeline needs its bindings")
                    })
                };
                let Pipeline = Pipeline {
                    Transcribe: Required(Bind(&Settings.Transcribe).await?)?,
                    Synthesize: Required(Bind(&Settings.Synthesize).await?)?,
                    Convert: Bind(&Settings.ConvertVoice).await?,
                    Language: Settings.Language.clone(),
                };
                for (Target, Capability) in [
                    (Some(&Pipeline.Transcribe), "Audio.Transcribe"),
                    (Some(&Pipeline.Synthesize), "Audio.Synthesize"),
                    (Pipeline.Convert.as_ref(), "Audio.ConvertVoice"),
                ] {
                    if let Some(Target) = Target
                        && Target.Capability.Id != Capability
                    {
                        return Err(Fault::New(
                            "Voice.Settings",
                            "A binding serves another capability",
                        )
                        .Param("Capability", Capability));
                    }
                }
                Arc::new(Connection)
                    .Pipeline(Arc::new(Pipeline), Inbound)
                    .await
            }
            VoiceMode::Provider => {
                let Target = Bind(&Settings.Realtime).await?.ok_or_else(|| {
                    Fault::New(
                        "Voice.Settings",
                        "The provider mode needs a realtime binding",
                    )
                })?;
                if Target.Capability.Id != "Audio.Realtime" {
                    return Err(Fault::New(
                        "Voice.Settings",
                        "A binding serves another capability",
                    )
                    .Param("Capability", "Audio.Realtime"));
                }
                Arc::new(Connection)
                    .Provider(Target, &Settings, Inbound)
                    .await
            }
        }
    }
}

impl Connection {
    async fn Ready(&self) {
        let mut Ready = Frame(VoiceHostFrameType::Ready);
        Ready.SampleRate = Some(LimitVoiceInputSampleRate);
        self.Tell(VoiceOutbound::Frame(Box::new(Ready))).await;
    }
    async fn Speaking(&self, Speaking: bool) {
        let mut Speech = Frame(VoiceHostFrameType::Speech);
        Speech.Speaking = Some(Speaking);
        self.Tell(VoiceOutbound::Frame(Box::new(Speech))).await;
    }
    async fn Text(&self, Type: VoiceHostFrameType, Turn: u64, Text: String) {
        let mut Said = Frame(Type);
        Said.Turn = Some(Turn);
        Said.Text = Some(Text);
        self.Tell(VoiceOutbound::Frame(Box::new(Said))).await;
    }
    async fn Ended(&self, Turn: u64, Run: Option<String>) {
        let mut Ended = Frame(VoiceHostFrameType::TurnEnded);
        Ended.Turn = Some(Turn);
        Ended.RunId = Run;
        self.Tell(VoiceOutbound::Frame(Box::new(Ended))).await;
    }
    async fn Interrupted(&self, Turn: u64, Heard: u64) {
        let mut Interrupted = Frame(VoiceHostFrameType::Interrupted);
        Interrupted.Turn = Some(Turn);
        Interrupted.HeardMilliseconds = Some(Heard);
        self.Tell(VoiceOutbound::Frame(Box::new(Interrupted))).await;
    }

    async fn Pipeline(
        self: Arc<Self>,
        Pipeline: Arc<Pipeline>,
        mut Inbound: mpsc::Receiver<VoiceInbound>,
    ) -> Result<()> {
        self.Ready().await;
        let mut Detector = Utterances::New(LimitVoiceInputSampleRate, LimitVoiceUtteranceSeconds);
        let (Report, mut Reports) = mpsc::channel::<Progress>(64);
        let mut Turn = 0u64;
        let mut Reply: Option<Reply> = None;
        loop {
            let Message = tokio::select! {
                Message = Inbound.recv() => Message,
                Some(Progress) = Reports.recv() => {
                    match (Progress, &mut Reply) {
                        (Progress::Run { Turn, Run }, Some(Reply)) if Reply.Turn == Turn => Reply.Run = Some(Run),
                        (Progress::Spoken { Turn, Sentence, Milliseconds }, Some(Reply)) if Reply.Turn == Turn => {
                            Reply.Spoken.push((Sentence, Milliseconds));
                            Reply.Sent += Milliseconds;
                        }
                        _ => {}
                    }
                    continue;
                }
            };
            let Audio = match Message {
                None => break,
                Some(VoiceInbound::Frame(Frame)) if Frame.Type == "Stop" => break,
                Some(VoiceInbound::Frame(Frame)) => {
                    if let Some(Played) = &Frame.Played
                        && let Some(Reply) =
                            Reply.as_mut().filter(|Reply| Reply.Turn == Played.Turn)
                    {
                        Reply.Played = Reply.Played.max(Played.Milliseconds.min(Reply.Sent));
                    }
                    continue;
                }
                Some(VoiceInbound::Audio(Audio)) => Audio,
            };
            for Signal in Detector.Push(&Audio) {
                match Signal {
                    Signal::Started => {
                        self.Speaking(true).await;
                        if let Some(Cut) = Reply.take_if(|Reply| Reply.Playing()) {
                            self.Interrupt(Cut).await;
                        }
                    }
                    Signal::Dropped => self.Speaking(false).await,
                    Signal::Ended(Utterance) => {
                        self.Speaking(false).await;
                        if let Some(Previous) = Reply.take() {
                            Previous.Cancel.cancel();
                        }
                        Turn += 1;
                        let Cancel = CancellationToken::new();
                        Reply = Some(Reply {
                            Turn,
                            Run: None,
                            Spoken: vec![],
                            Sent: 0,
                            Played: 0,
                            Cancel: Cancel.clone(),
                        });
                        let (Connection, Pipeline, Report) =
                            (self.clone(), Pipeline.clone(), Report.clone());
                        tokio::spawn(async move {
                            let Run = match Connection
                                .Answer(&Pipeline, Turn, Utterance, &Report, &Cancel)
                                .await
                            {
                                Ok(Run) => Run,
                                Err(Error) => {
                                    if !Cancel.is_cancelled() {
                                        Connection.Fail(&Error).await;
                                    }
                                    None
                                }
                            };
                            Connection.Ended(Turn, Run).await;
                        });
                    }
                }
            }
        }
        if let Some(Reply) = Reply {
            Reply.Cancel.cancel();
        }
        Ok(())
    }

    /// Stops a reply the user spoke over and marks its Run with what they heard.
    async fn Interrupt(&self, Reply: Reply) {
        Reply.Cancel.cancel();
        self.Interrupted(Reply.Turn, Reply.Played).await;
        if let Some(Run) = &Reply.Run {
            let Marked = self
                .Host
                .Store
                .RecordVoiceInterruption(
                    &self.Session,
                    Run,
                    json!({"RunId":Run,"Turn":Reply.Turn,"HeardMilliseconds":Reply.Played,"HeardText":Reply.Heard()}),
                )
                .await;
            if let Err(Error) = Marked {
                self.Fail(&Error).await;
            }
        }
    }

    /// One pipeline turn: transcription, the Run and its spoken reply.
    async fn Answer(
        &self,
        Pipeline: &Pipeline,
        Turn: u64,
        Utterance: Vec<u8>,
        Report: &mpsc::Sender<Progress>,
        Cancel: &CancellationToken,
    ) -> Result<Option<String>> {
        let Wave =
            ArmillaryDrivers::Media::Wave(&Utterance, LimitVoiceInputSampleRate as u32, 1, 16);
        // Stored as an audio attachment, which the transcription drivers accept.
        let mut Metadata = ArmillaryDrivers::Media::Inspect(&Wave)?.Properties;
        Metadata["Kind"] = json!("AudioAttachment");
        Metadata["VoiceTurn"] = json!(Turn);
        let Recording = self
            .Host
            .Store
            .PublishAttachment(&self.Session, &Wave, "audio/wav", Metadata)
            .await?;
        let Heard = self
            .Call(
                &Pipeline.Transcribe,
                &format!("{Turn}:Transcribe"),
                &json!({"ArtifactId":Recording.Id}),
                Cancel,
            )
            .await?;
        let Text = Words(&Heard.Data["Text"]).trim().to_owned();
        self.Text(VoiceHostFrameType::Heard, Turn, Text.clone())
            .await;
        if Text.is_empty() {
            return Ok(None);
        }
        let mut Changed = self.Host.EventsChanged(&self.Caller, &self.Session).await?;
        let Run = self
            .Host
            .StartRun(
                &self.Caller,
                &self.Session,
                &format!("voice-{}-{Turn}", self.Name),
                RunRequest {
                    TimeZone: None,
                    Input: Text,
                    AttemptOf: None,
                    Workflow: None,
                    Skill: None,
                    Compaction: None,
                    Controls: None,
                    Attachments: None,
                    CompactionWindow: None,
                },
            )
            .await?;
        if Report
            .send(Progress::Run {
                Turn,
                Run: Run.Id.clone(),
            })
            .await
            .is_err()
        {
            return Ok(Some(Run.Id));
        }
        let (Sentence, Sentences) = mpsc::channel::<String>(32);
        let Speaker = self.Speak(Pipeline, Turn, Sentences, Report, Cancel);
        let Reader = self.Follow(&Run.Id, Turn, &mut Changed, Sentence, Cancel);
        let (Read, Spoke) = tokio::join!(Reader, Speaker);
        Read.and(Spoke).map(|()| Some(Run.Id))
    }

    /// Streams the Run's reply text and hands each finished sentence to the speaker.
    async fn Follow(
        &self,
        Run: &str,
        Turn: u64,
        Changed: &mut ArmillaryStore::Subscription,
        Sentence: mpsc::Sender<String>,
        Cancel: &CancellationToken,
    ) -> Result<()> {
        let mut After = 0u64;
        let mut Splitter = Sentences::default();
        loop {
            let Page = self
                .Host
                .Events(&self.Caller, &self.Session, After, LimitEventPage as u32)
                .await?;
            let Full = Page.len() == LimitEventPage as usize;
            for Event in Page {
                After = Event
                    .Sequence
                    .parse()
                    .map_err(|_| Fault::New("Event.Sequence", "Invalid event sequence"))?;
                if Event.RunId.as_deref() != Some(Run) {
                    continue;
                }
                match Event.Type.as_str() {
                    "Model.Text" => {
                        let Text = Words(&Event.Payload["Text"]).to_owned();
                        for Finished in Splitter.Push(&Text) {
                            if Sentence.send(Finished).await.is_err() {
                                return Ok(());
                            }
                        }
                        self.Text(VoiceHostFrameType::Reply, Turn, Text).await;
                    }
                    "Run.State"
                        if !matches!(
                            Event.Payload["State"].as_str(),
                            Some("Queued" | "Running" | "AwaitingPermission")
                        ) =>
                    {
                        if let Some(Last) = Splitter.Finish()
                            && Sentence.send(Last).await.is_err()
                        {
                            return Ok(());
                        }
                        return Ok(());
                    }
                    _ => {}
                }
            }
            if Full {
                continue;
            }
            tokio::select! {
                () = Cancel.cancelled() => return Ok(()),
                () = Changed.Changed() => {}
            }
        }
    }

    /// Reads the sentences aloud in order and sends their audio.
    async fn Speak(
        &self,
        Pipeline: &Pipeline,
        Turn: u64,
        mut Sentences: mpsc::Receiver<String>,
        Report: &mpsc::Sender<Progress>,
        Cancel: &CancellationToken,
    ) -> Result<()> {
        let mut Index = 0;
        while let Some(Sentence) = tokio::select! {
            () = Cancel.cancelled() => None,
            Sentence = Sentences.recv() => Sentence,
        } {
            Index += 1;
            let mut Input = json!({"Text":Sentence});
            if let Some(Language) = &Pipeline.Language {
                Input["Language"] = json!(Language);
            }
            let Spoken = self
                .Call(
                    &Pipeline.Synthesize,
                    &format!("{Turn}:Synthesize:{Index}"),
                    &Input,
                    Cancel,
                )
                .await?;
            let mut Audio = Words(&Spoken.Data["AudioArtifactId"]).to_owned();
            if let Some(Convert) = &Pipeline.Convert {
                let Converted = self
                    .Call(
                        Convert,
                        &format!("{Turn}:Convert:{Index}"),
                        &json!({"ArtifactId":Audio}),
                        Cancel,
                    )
                    .await?;
                Audio = Words(&Converted.Data["AudioArtifactId"]).to_owned();
            }
            let (_, Bytes) = self.Host.Store.Artifact(&self.Session, &Audio).await?;
            let (Pcm, Rate) = Mono(&Bytes)?;
            let Milliseconds = (Pcm.len() as u64 / 2) * 1000 / u64::from(Rate);
            if Cancel.is_cancelled() {
                break;
            }
            self.Tell(VoiceOutbound::Audio { Turn, Rate, Pcm }).await;
            if Report
                .send(Progress::Spoken {
                    Turn,
                    Sentence,
                    Milliseconds,
                })
                .await
                .is_err()
            {
                break;
            }
        }
        Ok(())
    }
}

/// The samples of a WAV as signed 16-bit mono, with their rate.
fn Mono(Bytes: &[u8]) -> Result<(Vec<u8>, u32)> {
    let (Data, Rate, Channels, Bits) = ArmillaryDrivers::Media::WavePcm(Bytes)
        .ok_or_else(|| Fault::New("Voice.Audio", "Synthesized speech is not PCM WAV"))?;
    let Channels = usize::from(Channels.max(1));
    let Width = match Bits {
        16 => 2,
        24 => 3,
        32 => 4,
        _ => return Err(Fault::New("Voice.Audio", "Unsupported sample width")),
    };
    let mut Out = Vec::with_capacity(Data.len() / Channels / Width * 2);
    for Frame in Data.chunks_exact(Width * Channels) {
        let Sum: i64 = Frame
            .chunks_exact(Width)
            .map(|Sample| {
                // The two most significant bytes of a little-endian sample.
                i64::from(i16::from_le_bytes([Sample[Width - 2], Sample[Width - 1]]))
            })
            .sum();
        Out.extend_from_slice(&((Sum / Channels as i64) as i16).to_le_bytes());
    }
    Ok((Out, Rate))
}

impl Connection {
    async fn Provider(
        self: Arc<Self>,
        Target: ResolvedCapability,
        Settings: &VoiceSettings,
        mut Inbound: mpsc::Receiver<VoiceInbound>,
    ) -> Result<()> {
        let (Microphone, Heard) = mpsc::channel::<Inbound>(256);
        let (Speaker, mut Replies) = mpsc::channel::<Outbound>(256);
        let Capabilities = &self.Host.Gateway.Capabilities;
        let _Share = match (&Settings.ScreenSpeed, &Settings.Realtime) {
            (Some(Speed), Some(Binding)) => Some(Capabilities.Screens.Subscribe(
                &self.Session,
                Binding,
                Speed,
                &Microphone,
            )?),
            _ => None,
        };
        let Links = Capabilities.Links.clone();
        let Name = Links.Register(Link {
            Inbound: Heard,
            Outbound: Speaker,
        })?;
        let mut Input = json!({"Link":Name});
        if let Some(Instructions) = &Settings.Instructions {
            Input["Instructions"] = json!(Instructions);
        }
        if let Some(Voice) = &Settings.Voice {
            Input["Voice"] = json!(Voice);
        }
        // The call is driven alone: forwarding and recording run in their own
        // tasks, so the call is never left unpolled while it holds the store.
        let Forwarder = tokio::spawn(async move {
            while let Some(Message) = Inbound.recv().await {
                let Sent = match Message {
                    VoiceInbound::Audio(Audio) => Inbound::Audio(Audio),
                    VoiceInbound::Frame(Frame) => match &Frame.Played {
                        Some(Played) => Inbound::Played {
                            Turn: Played.Turn,
                            Milliseconds: Played.Milliseconds,
                        },
                        // Stop ends the provider session and settles its call.
                        None if Frame.Type == "Stop" => break,
                        None => continue,
                    },
                };
                if Microphone.send(Sent).await.is_err() {
                    break;
                }
            }
        });
        let Relayer = {
            let Connection = self.clone();
            let Target = Target.clone();
            tokio::spawn(async move {
                // Where each interrupted reply was cut, until its turn is recorded.
                let mut Cuts = std::collections::HashMap::new();
                while let Some(Reply) = Replies.recv().await {
                    Connection.Relay(&Target, Reply, &mut Cuts).await;
                }
            })
        };
        self.Ready().await;
        let Never = CancellationToken::new();
        let Result = self.Call(&Target, "Realtime", &Input, &Never).await;
        // A link the driver never took still holds the reply sender.
        Links.Forget(&Name);
        Forwarder.abort();
        if Relayer.await.is_err() {
            eprintln!("Voice turn recording stopped");
        }
        match Result {
            Ok(_) => Ok(()),
            Err(Error) => {
                self.Fail(&Error).await;
                Err(Error)
            }
        }
    }

    async fn Relay(
        &self,
        Target: &ResolvedCapability,
        Reply: Outbound,
        Cuts: &mut std::collections::HashMap<u64, u64>,
    ) {
        match Reply {
            Outbound::Speaking(Speaking) => self.Speaking(Speaking).await,
            Outbound::Heard { Turn, Text } => {
                self.Text(VoiceHostFrameType::Heard, Turn, Text).await
            }
            Outbound::Reply { Turn, Text } => {
                self.Text(VoiceHostFrameType::Reply, Turn, Text).await
            }
            Outbound::Audio { Turn, Rate, Pcm } => {
                self.Tell(VoiceOutbound::Audio { Turn, Rate, Pcm }).await
            }
            Outbound::Interrupted {
                Turn,
                HeardMilliseconds,
            } => {
                Cuts.insert(Turn, HeardMilliseconds);
                self.Interrupted(Turn, HeardMilliseconds).await;
            }
            Outbound::TurnEnded {
                Turn,
                User,
                Assistant,
                Interrupted,
            } => {
                let Recorded = self
                    .Host
                    .Store
                    .RecordVoiceExchange(
                        &self.Session,
                        ArmillaryStore::VoiceExchange {
                            Key: &format!("voice-{}-{Turn}", self.Name),
                            User: &User,
                            Assistant: &Assistant,
                            Detail: json!({"Binding":{"Id":Target.Binding.Id,"Revision":Target.Binding.Revision},"Model":Target.Binding.Model,"Turn":Turn,"Interrupted":Interrupted}),
                        },
                    )
                    .await;
                let Run = match Recorded {
                    Ok(Run) => Run,
                    Err(Error) => return self.Fail(&Error).await,
                };
                // The assistant message holds what the user heard; the mark says where it was cut.
                if let Some(Heard) = Cuts.remove(&Turn).filter(|_| Interrupted) {
                    let Marked = self
                        .Host
                        .Store
                        .RecordVoiceInterruption(
                            &self.Session,
                            &Run,
                            json!({"RunId":Run,"Turn":Turn,"HeardMilliseconds":Heard,"HeardText":Assistant}),
                        )
                        .await;
                    if let Err(Error) = Marked {
                        self.Fail(&Error).await;
                    }
                }
                self.Ended(Turn, Some(Run)).await;
            }
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AnInterruptedReplyKeepsTheSentencesHeard() {
        let Reply = Reply {
            Turn: 1,
            Run: None,
            Spoken: vec![("One. ".into(), 1000), ("Two three.".into(), 1000)],
            Sent: 2000,
            Played: 1500,
            Cancel: CancellationToken::new(),
        };
        assert!(Reply.Playing());
        assert_eq!(Reply.Heard(), "One. Two t");
    }

    #[test]
    fn StereoSpeechBecomesMono() {
        let Pcm: Vec<u8> = [100i16, 300, -100, -300]
            .iter()
            .flat_map(|S| S.to_le_bytes())
            .collect();
        let Wave = ArmillaryDrivers::Media::Wave(&Pcm, 32_000, 2, 16);
        let (Mono, Rate) = Mono(&Wave).unwrap();
        assert_eq!(Rate, 32_000);
        let Samples: Vec<i16> = Mono
            .as_chunks::<2>()
            .0
            .iter()
            .map(|P| i16::from_le_bytes(*P))
            .collect();
        assert_eq!(Samples, vec![200, -200]);
    }
}
