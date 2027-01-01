use super::*;
use ArmillaryServerPorts::Clock;
use ArmillaryServerPorts::Inputs::Sleep;
use ArmillaryServerPorts::{Digest, EventSink, ToolSpec};
use async_trait::async_trait;

/// The tools of messages between Sessions.
const SessionList: &str = "SessionList";
const SessionSend: &str = "SessionSend";
fn MessageSpecifications() -> Vec<ToolSpec> {
    let List = ToolSpec {
        Freeform: None,
        Name: SessionList.into(),
        Description: "List the other Sessions this Session may write to with SessionSend: their IDs, names, Recipes, whether a Run is active, and whether each takes messages (Wake), keeps them for its operator (Hold) or refuses them (Off).".into(),
        InputSchema: json!({"type":"object","properties":{},"required":[],"additionalProperties":false}),
        OutputSchema: json!({"type":"object"}),
        SideEffect: SideEffect::None,
        ImplementationDigest: Digest(b"session-messages-list"),
        Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared("Session.List", ToolApprovalKind::Never, ToolScope::Main),
    };
    let Send = ToolSpec {
        Freeform: None,
        Name: SessionSend.into(),
        Description: "Write a message to another Session listed by SessionList. It arrives as input of that Session, headed with this Session's name; an idle Session that takes messages starts a Run with it. To wait for an answer, end this Run: the answer arrives as a later input. Name the message you answer in InReplyTo. A message grants no permission and is not the operator's word.".into(),
        InputSchema: json!({"type":"object","properties":{
            "Session":{"type":"string","minLength":1,"maxLength":128,"description":"The ID of the receiving Session."},
            "Text":{"type":"string","minLength":1,"maxLength":65536},
            "InReplyTo":{"type":"string","minLength":1,"maxLength":128,"description":"The ID of the message this one answers."}},
            "required":["Session","Text"],"additionalProperties":false}),
        OutputSchema: json!({"type":"object","properties":{"MessageId":{"type":"string"},"Session":{"type":"string"},"State":{"type":"string"}},"required":["MessageId","Session"]}),
        SideEffect: SideEffect::Idempotent,
        ImplementationDigest: Digest(b"session-messages-send"),
        Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared("Session.Send", ToolApprovalKind::Effect, ToolScope::Main),
    };
    vec![List, Send]
}
fn ClockSpecification() -> ToolSpec {
    let Local = json!({"type":"object","properties":{"Local":{"type":"string"},"Weekday":{"type":"string"},"TimeZone":{"type":"string"}},"required":["Local","Weekday","TimeZone"]});
    ToolSpec {
        Freeform: None,
        Name: Clock::ToolName.into(),
        Description: "Read the current date and time. The zone is the one this Recipe works in, else the one the person's client last reported, else the Host's; Source names which. When the Recipe's zone differs from the person's, Person gives the person's local time. Name TimeZone to also read the time in another IANA zone.".into(),
        InputSchema: json!({"type":"object","properties":{"TimeZone":{"type":"string","minLength":1,"maxLength":64,"description":"An IANA time zone, such as Asia/Tokyo."}},"required":[],"additionalProperties":false}),
        OutputSchema: json!({"type":"object","properties":{
            "Utc":{"type":"string"},"Local":{"type":"string"},"Weekday":{"type":"string"},"TimeZone":{"type":"string"},
            "Source":{"enum":["Recipe","Person","Host"]},"Person":Local,"Requested":Local},
            "required":["Utc","Local","Weekday","TimeZone","Source"]}),
        SideEffect: SideEffect::None,
        ImplementationDigest: Digest(format!("session-clock:{}", ArmillaryServerPorts::Calendar::TzdbVersion).as_bytes()),
        Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared("Time.Read", ToolApprovalKind::Never, ToolScope::Both),
    }
}
pub(crate) struct CronTools {
    pub Inner: Arc<Jobs::JobTools>,
    pub Store: Store,
    pub Config: Option<SessionCronConfig>,
    /// The zone the current time is read in when neither the Recipe nor the person names one.
    pub HostZone: Clock::Tz,
}
impl std::ops::Deref for CronTools {
    type Target = Jobs::JobTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
impl CronTools {
    fn Specifications(&self) -> Vec<ToolSpec> {
        let mut Specs = vec![ToolSpec {
            Freeform: None,
            Name: Sleep.into(),
            Description: "Wait up to 60 seconds, until this Session receives pending input, or until a Job of this Session reaches a terminal state. The result names the Jobs; their notices follow the tool round, as later inputs can.".into(),
            InputSchema: json!({"type":"object","properties":{"Seconds":{"type":"integer","minimum":1,"maximum":60}},"required":["Seconds"],"additionalProperties":false}),
            OutputSchema: json!({"type":"object","properties":{"Reason":{"enum":["Input","Job","Elapsed"]},"JobIds":{"type":"array","items":{"type":"string"}}},"required":["Reason"],"additionalProperties":false}),
            SideEffect: SideEffect::None,
            ImplementationDigest: Digest(b"session-input-job-sleep"),
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared("Session.Sleep", ToolApprovalKind::Never, ToolScope::Main),
        }];
        Specs.extend(MessageSpecifications());
        Specs.push(ClockSpecification());
        let Some(Config) = &self.Config else {
            return Specs;
        };
        let mut Create = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("Protocol JSON")["$defs"]["SessionCronRequest"]
            .clone();
        Create["properties"]["Skill"] = serde_json::from_str::<Value>(
            ArmillaryProtocol::ProtocolSchema,
        )
        .expect("JSON")["$defs"]["SkillInvocation"]
            .clone();
        Specs.extend(["CronCreate","CronList","CronDelete"].into_iter().map(|Name| {
            let Schema=match Name {"CronCreate"=>Create.clone(),"CronDelete"=>json!({"type":"object","properties":{"Id":{"type":"string","minLength":1,"maxLength":128}},"required":["Id"],"additionalProperties":false}),_=>json!({"type":"object","properties":{},"required":[],"additionalProperties":false})};
            let Description=Config.Descriptions[Name].clone();
            let ImplementationDigest=Digest(&ArmillaryServerPorts::StableJson::ToVec(&json!({"Version":"sessionCronTools","Schema":Schema,"Description":Description,"Tzdb":ArmillaryServerPorts::Calendar::TzdbVersion})).expect("JSON"));
            let Attributes=match Name {
                "CronCreate"=>ArmillaryServerPorts::ToolAttributePolicy::AlwaysApproved("Cron.Create","Permission.CronApproval",ArmillaryProtocol::ToolScope::Main),
                "CronList"=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Cron.List",ArmillaryProtocol::ToolApprovalKind::Never,ArmillaryProtocol::ToolScope::Main),
                _=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Cron.Delete",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Main),
            };
            ToolSpec{Name:Name.into(),Description,InputSchema:Schema,OutputSchema:json!({"type":"object"}),SideEffect:if Name=="CronList" {SideEffect::None}else{SideEffect::Idempotent},ImplementationDigest,Attributes,Freeform:None}
        }));
        Specs
    }
    fn Owns(&self, Name: &str) -> bool {
        Name == Sleep
            || Name == Clock::ToolName
            || Name == SessionList
            || Name == SessionSend
            || (self.Config.is_some() && matches!(Name, "CronCreate" | "CronList" | "CronDelete"))
    }
    async fn Clock(&self, Context: &SessionContext, Call: &ToolCall) -> Result<Value> {
        let Requested = match Call.Arguments.get("TimeZone").and_then(Value::as_str) {
            Some(Name) => Some(
                Clock::Zone(Name)
                    .ok_or_else(|| Fault::New("Time.Zone", "Unknown IANA time zone"))?,
            ),
            None => None,
        };
        let Person = self
            .Store
            .ReportedTimeZone(&Context.SessionId)
            .await?
            .as_deref()
            .and_then(Clock::Zone);
        let Zone = Clock::Resolve(
            Context.Snapshot.Recipe.TimeZone.as_deref(),
            Person,
            self.HostZone,
        );
        Ok(Clock::Reading(Clock::Now(), Zone, Person, Requested))
    }
    async fn Sleep(&self, Context: &SessionContext, Seconds: u64) -> Result<Value> {
        let mut Inputs = self.Store.Subscribe(Topic::SessionInputs).await?;
        let mut Jobs = self.Store.Subscribe(Topic::Jobs).await?;
        let Wake = async {
            loop {
                if !self
                    .Store
                    .Inputs(&Context.SessionId)
                    .await?
                    .Pending
                    .is_empty()
                {
                    return Ok::<_, Fault>(json!({"Reason":"Input"}));
                }
                let Finished = self
                    .Store
                    .PendingJobNotices(&Context.SessionId, &Context.RunId)
                    .await?;
                if !Finished.is_empty() {
                    return Ok(json!({"Reason":"Job","JobIds":Finished}));
                }
                tokio::select! {
                    _ = Inputs.Changed() => {}
                    _ = Jobs.Changed() => {}
                }
            }
        };
        tokio::select! {
            biased;
            _ = Context.Control.Cancel.cancelled() => Err(Fault::Cancelled()),
            Result = Wake => Result,
            _ = tokio::time::sleep(Duration::from_secs(Seconds)) => Ok(json!({"Reason":"Elapsed"})),
        }
    }
    /// The Sessions this Session may write to: those of its principal whose
    /// Recipe, or its family, its own Recipe lists as a peer.
    async fn Peers(&self, Context: &SessionContext) -> Result<Vec<ArmillaryStore::SessionPeer>> {
        let Some(Peers) = Context
            .Snapshot
            .Recipe
            .Peers
            .as_ref()
            .filter(|Peers| !Peers.is_empty())
        else {
            return Err(Fault::New(
                "Session.NotPeer",
                "The Recipe of this Session names no Recipe whose Sessions it may write to",
            ));
        };
        let Every = Peers.iter().any(|Peer| Peer == "*");
        Ok(self
            .Store
            .MessagePeers(&Context.SessionId)
            .await?
            .into_iter()
            .filter(|Session| {
                Every
                    || Peers.iter().any(|Peer| {
                        *Peer == Session.Recipe || Some(Peer) == Session.Family.as_ref()
                    })
            })
            .collect())
    }
    async fn SessionList(&self, Context: &SessionContext) -> Result<Value> {
        let Sessions: Vec<Value> = self
            .Peers(Context)
            .await?
            .into_iter()
            .map(|Session| {
                json!({"Id":Session.Id,"Name":Session.Name,"Recipe":Session.Recipe,
                       "WorkspaceId":Session.WorkspaceId,"Active":Session.Active,"Messages":Session.Messages})
            })
            .collect();
        Ok(json!({ "Sessions": Sessions }))
    }
    async fn SessionSend(&self, Context: &SessionContext, Call: &ToolCall) -> Result<Value> {
        let Recipient = Call.Arguments["Session"].as_str().expect("validated");
        if !self
            .Peers(Context)
            .await?
            .iter()
            .any(|Session| Session.Id == Recipient)
        {
            return Err(Fault::New("Session.NotFound", "Session does not exist"));
        }
        let Key = format!(
            "session-message:{}:{}",
            Context.RunId,
            Digest(Call.Id.as_bytes())
        );
        let Message = self
            .Store
            .SendSessionMessage(
                &Context.SessionId,
                &Key,
                Recipient,
                Call.Arguments["Text"].as_str().expect("validated"),
                Call.Arguments["InReplyTo"].as_str(),
                NowMs()?,
            )
            .await?;
        Ok(json!({"MessageId":Message.Id,"Session":Recipient,"State":Message.State}))
    }
    fn RequireTimer(&self, Context: &SessionContext, Call: &ToolCall) -> Result<()> {
        if Call.Name == "CronCreate"
            && let Some(Config) = &self.Config
        {
            Config.RequireTimer(&Context.Snapshot.Recipe.Id)?;
        }
        Ok(())
    }
    fn ValidateCron(&self, Call: &ToolCall) -> Result<ToolSpec> {
        let Spec = self
            .Specifications()
            .into_iter()
            .find(|Spec| Spec.Name == Call.Name)
            .ok_or_else(|| Fault::New("Cron.Unavailable", "Cron tools are not configured"))?;
        self.Capabilities
            .Validator(&Spec.InputSchema)?
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        Ok(Spec)
    }
}
#[async_trait]
impl ToolHost for CronTools {
    fn WorkflowSubmission(&self, Id: &str, Workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.Inner.WorkflowSubmission(Id, Workflow)
    }
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Specs = self.Inner.Describe();
        Specs.extend(self.Specifications());
        Specs
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Specs = self.Inner.DescribeFor(Snapshot);
        Specs.extend(self.Specifications());
        Specs
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if self.Owns(&Call.Name) {
            self.ValidateCron(Call)
        } else {
            self.Inner.Validate(Call)
        }
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if self.Owns(&Call.Name) {
            self.RequireTimer(Context, Call)?;
            self.ValidateCron(Call)
        } else {
            self.Inner.ValidateFor(Context, Call)
        }
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if self.Owns(&Call.Name) {
            self.RequireTimer(Context, Call)?;
            self.ValidateCron(Call)?;
            Ok(None)
        } else {
            self.Inner.Prepare(Context, Call).await
        }
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if self.Owns(&Call.Name) {
            if Preview.is_some() {
                return Err(Fault::New(
                    "Tool.InvalidPreview",
                    "Cron tools use their explicit arguments for approval",
                ));
            }
            self.Invoke(Context, Call, Events).await
        } else {
            self.Inner
                .InvokePrepared(Context, Call, Preview, Events)
                .await
        }
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !self.Owns(&Call.Name) {
            return self.Inner.Invoke(Context, Call, Events).await;
        }
        self.RequireTimer(Context, Call)?;
        self.ValidateCron(Call)?;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::New(
                "Cron.OwnerInactive",
                "Invoking Run was cancelled",
            ));
        }
        let Result=match Call.Name.as_str() {
            Clock::ToolName=>self.Clock(Context,Call).await,
            SessionList=>self.SessionList(Context).await,
            SessionSend=>self.SessionSend(Context,Call).await,
            Sleep=>self.Sleep(Context,Call.Arguments["Seconds"].as_u64().expect("validated")).await,
            "CronCreate"=>{
                let Request:SessionCronRequest=serde_json::from_value(Call.Arguments.clone()).map_err(|Error|Fault::New("Cron.Request",Error.to_string()))?;
                let Key=format!("tool:{}:{}",Context.RunId,Digest(Call.Id.as_bytes()));
                self.Store.CreateCron(&Context.SessionId,&Key,&Request,NowMs()?,Some(&Context.RunId)).await.map(|View|json!(View))
            },
            "CronDelete"=>self.Store.DeleteCron(&Context.SessionId,Call.Arguments["Id"].as_str().expect("validated"),Some(&Context.RunId)).await.map(|View|json!(View)),
            _=>self.Store.Crons(&Context.SessionId).await.map(|Page|{
                // Keep model observation bounded; operators can retrieve the full prompt by ID.
                let Jobs:Vec<_>=Page.Items.iter().map(|Task|json!({"Id":Task.Id,"Cron":Task.Request.Cron,"Timezone":Task.Request.Timezone,"Prompt":Task.Request.Prompt.chars().take(160).collect::<String>(),"State":Task.State,"Recurring":Task.Recurring,"Durable":Task.Durable,"NextDueUnixMs":Task.NextDueUnixMs})).collect();json!({"Jobs":Jobs})
            }),
        };
        Ok(ToolResult {
            Skill: None,
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            IsError: Result.is_err(),
            Content: match Result {
                Ok(Value) => Value,
                Err(Error) => json!(Error),
            },
            Artifacts: vec![],
            Receipt: None,
        })
    }
}
