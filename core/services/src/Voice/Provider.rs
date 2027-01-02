//! A provider realtime model serves the whole connection as one capability
//! call. Its turns are recorded in the Session, and it may hand work to the
//! Session's Recipe.
use super::*;
use crate::CapabilityRouting::ScreenFrames::Glance;
use ArmillaryServerPorts::Realtime::{Inbound, Link, Outbound};

mod Delegation;

/// While the person goes on speaking, the screen is looked at again this
/// often and this many times.
const Glancing: std::time::Duration = std::time::Duration::from_secs(3);
const Glimpses: u32 = 3;

/// Asks for the screen while the person speaks.
struct Eyes {
    Glances: mpsc::Sender<Glance>,
    Speech: Utterances,
    Last: Option<(std::time::Instant, u32)>,
}
impl Eyes {
    fn Hear(&mut self, Pcm: &[u8]) {
        for Signal in self.Speech.Push(Pcm) {
            self.Last = match Signal {
                Signal::Started => Some((std::time::Instant::now(), 0)),
                Signal::Ended(_) | Signal::Dropped => None,
            };
            if self.Last.is_some() {
                self.Glance();
            }
        }
        if let Some((At, Count)) = self.Last
            && Count < Glimpses
            && At.elapsed() >= Glancing
        {
            self.Last = Some((std::time::Instant::now(), Count + 1));
            self.Glance();
        }
    }
    fn Glance(&self) {
        // One that finds others waiting adds nothing.
        drop(self.Glances.try_send(Glance::Spoken));
    }
}

/// One finished exchange with the speech model, waiting to be recorded.
struct Exchange {
    Turn: u64,
    User: String,
    Assistant: String,
    Detail: Value,
    /// Milliseconds of the reply the user heard before speaking over it.
    Cut: Option<u64>,
}

impl Connection {
    pub(super) async fn Provider(
        self: Arc<Self>,
        Target: ResolvedCapability,
        Settings: &VoiceSettings,
        mut Inbound: mpsc::Receiver<VoiceInbound>,
    ) -> Result<()> {
        let (Microphone, Heard) = mpsc::channel::<Inbound>(256);
        let (Speaker, mut Replies) = mpsc::channel::<Outbound>(256);
        let Capabilities = &self.Host.Gateway.Capabilities;
        let Share = match (&Settings.ScreenSpeed, &Settings.Realtime) {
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
        let Delegate = Settings.Delegate == Some(true);
        if Delegate {
            Input["Instructions"] = json!(Delegation::Instructions(
                Settings.Instructions.as_deref(),
                Share.is_some()
            ));
            Input["Tools"] = Delegation::Tools(Share.is_some());
        }
        // Answers go back without keeping the provider session open.
        let Back = Microphone.downgrade();
        let (Glances, Asked) = mpsc::channel(4);
        let Glances = Share.is_some().then_some(Glances);
        let mut Eyes = Glances.clone().map(|Glances| Eyes {
            Glances,
            Speech: Utterances::New(LimitVoiceInputSampleRate, 60),
            Last: None,
        });
        // The call is driven alone: forwarding and recording run in their own
        // tasks, so the call is never left unpolled while it holds the store.
        let Forwarder = tokio::spawn(async move {
            while let Some(Message) = Inbound.recv().await {
                let Sent = match Message {
                    VoiceInbound::Audio(Audio) => {
                        if let Some(Eyes) = &mut Eyes {
                            Eyes.Hear(&Audio);
                        }
                        Inbound::Audio(Audio)
                    }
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
        let (Record, Recorded) = mpsc::unbounded_channel();
        self.Host.Tasks.spawn(self.clone().Keep(Recorded));
        let Relayer = {
            let Connection = self.clone();
            let Target = Target.clone();
            tokio::spawn(async move {
                // Where each interrupted reply was cut, until its turn is recorded.
                let mut Cuts = std::collections::HashMap::new();
                let Watched = Arc::new(Delegation::Watched::New(Glances));
                while let Some(Reply) = Replies.recv().await {
                    match Reply {
                        Outbound::Called {
                            Id,
                            Name,
                            Arguments,
                        } => {
                            // Speech goes on while a picture is taken.
                            if Name == "Look" {
                                let (Connection, Back, Watched) =
                                    (Connection.clone(), Back.clone(), Watched.clone());
                                tokio::spawn(async move {
                                    Connection
                                        .Called(&Back, &Watched, Id, Name, Arguments)
                                        .await
                                });
                                continue;
                            }
                            Connection
                                .Called(&Back, &Watched, Id, Name, Arguments)
                                .await
                        }
                        Reply => Connection.Relay(&Target, Reply, &mut Cuts, &Record).await,
                    }
                }
            })
        };
        let Driver = &Target.Instance.Driver;
        let Shower = match (
            Share.as_ref().and_then(|Share| Share.Looked()),
            Capabilities
                .Driver(Driver)
                .ok()
                .and_then(|Driver| Driver.WatchInterval()),
            self.Host.Jobs.Manager(),
        ) {
            (Some(Looked), Some(Every), Some(Jobs)) => {
                let (Jobs, Screens) = (Jobs.clone(), Capabilities.Screens.clone());
                let Own = (self.Caller.clone(), self.Context.clone());
                Some(tokio::spawn(async move {
                    Jobs.KeepShowing(Screens, Own, Looked, Asked, Every).await
                }))
            }
            // Whoever asks for a picture is told at once that there is none.
            _ => {
                drop(Asked);
                None
            }
        };
        self.Ready().await;
        let Never = CancellationToken::new();
        let Result = self.Call(&Target, "Realtime", &Input, &Never).await;
        // A link the driver never took still holds the reply sender.
        Links.Forget(&Name);
        Forwarder.abort();
        if let Some(Shower) = Shower {
            Shower.abort();
        }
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
        Record: &mpsc::UnboundedSender<Exchange>,
    ) {
        match Reply {
            Outbound::Called { .. } => {}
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
                let Exchange = Exchange {
                    Turn,
                    User,
                    Assistant,
                    Detail: json!({"Binding":{"Id":Target.Binding.Id,"Revision":Target.Binding.Revision},"Model":Target.Binding.Model,"Turn":Turn,"Interrupted":Interrupted}),
                    // The assistant message holds what the user heard; the mark says where it was cut.
                    Cut: Cuts.remove(&Turn).filter(|_| Interrupted),
                };
                if Record.send(Exchange).is_err() {
                    eprintln!("Voice turn recording stopped");
                }
            }
        }
    }

    /// Records each exchange in order. One that ends while a Run is at work
    /// waits for it, so that the Run's calls and their results stay together.
    async fn Keep(self: Arc<Self>, mut Exchanges: mpsc::UnboundedReceiver<Exchange>) {
        while let Some(Exchange) = Exchanges.recv().await {
            let Turn = Exchange.Turn;
            tokio::select! {
                () = self.Host.Shutdown.cancelled() => return,
                Kept = self.KeepOne(Exchange) => match Kept {
                    Ok(Run) => self.Ended(Turn, Some(Run)).await,
                    Err(Error) => self.Fail(&Error).await,
                },
            }
        }
    }

    async fn KeepOne(&self, Exchange: Exchange) -> Result<String> {
        let Turn = Exchange.Turn;
        let Store = &self.Host.Store;
        let Key = format!("voice-{}-{Turn}", self.Name);
        let mut Changed = self.Host.EventsChanged(&self.Caller, &self.Session).await?;
        let Run = loop {
            let Recorded = Store
                .RecordVoiceExchange(
                    &self.Session,
                    ArmillaryStore::VoiceExchange {
                        Key: &Key,
                        User: &Exchange.User,
                        Assistant: &Exchange.Assistant,
                        Detail: Exchange.Detail.clone(),
                    },
                )
                .await;
            match Recorded {
                Err(Error) if Error.Code == "Run.Active" => Changed.Changed().await,
                Recorded => break Recorded?,
            }
        };
        if let Some(Heard) = Exchange.Cut {
            Store
                .RecordVoiceInterruption(
                    &self.Session,
                    &Run,
                    json!({"RunId":Run,"Turn":Turn,"HeardMilliseconds":Heard,"HeardText":Exchange.Assistant}),
                )
                .await?;
        }
        Ok(Run)
    }
}
