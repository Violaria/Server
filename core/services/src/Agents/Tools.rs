use super::*;
use ArmillaryServerPorts::{Digest, EventSink, ToolSpec};
use async_trait::async_trait;

pub(crate) struct AgentTools {
    pub Inner: Arc<Memory::MemoryTools>,
    Descriptions: BTreeMap<String, String>,
    Host: Arc<ServiceLink<Host>>,
    Execution: Option<String>,
}
/// Arguments of the team tools besides the team.
#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct TeamArguments {
    Team: String,
    Description: Option<String>,
    Input: String,
    Stop: bool,
}
/// The states of an execution that is over.
const Over: [&str; 3] = ["Completed", "Failed", "Cancelled"];

/// Arguments of AgentResult besides the addressed Agent; a read that states no
/// wait returns the current state at once.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ResultArguments {
    ExecutionId: Option<String>,
    #[serde(default)]
    WaitMs: u64,
}
impl std::ops::Deref for AgentTools {
    type Target = Memory::MemoryTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
impl AgentTools {
    #[cfg(test)]
    pub(crate) fn HostLink(&self) -> Arc<ServiceLink<Host>> {
        self.Host.clone()
    }
    fn OwningHost(&self) -> Result<Arc<Host>> {
        self.Host
            .Resolve()
            .ok_or_else(|| Fault::New("Server.Stopping", "Agent Host is unavailable"))
    }
    pub fn New(
        Inner: Arc<Memory::MemoryTools>,
        Descriptions: BTreeMap<String, String>,
        Host: Arc<ServiceLink<Host>>,
    ) -> Result<Self> {
        if Inner
            .Describe()
            .iter()
            .any(|ToolSpec| Tools.contains(&ToolSpec.Name.as_str()))
        {
            return Err(Fault::New(
                "Tool.Duplicate",
                "Worker duplicates reserved Agent tool",
            ));
        }
        Ok(Self {
            Inner,
            Descriptions,
            Host,
            Execution: None,
        })
    }
    pub fn Scoped(&self, Execution: &str) -> Self {
        Self {
            Inner: self.Inner.clone(),
            Descriptions: self.Descriptions.clone(),
            Host: self.Host.clone(),
            Execution: Some(Execution.into()),
        }
    }
    fn Origin(&self, Context: &SessionContext) -> AgentOrigin {
        if let Some(Id) = &self.Execution {
            AgentOrigin::Execution(AgentExecutionOrigin {
                Kind: "Execution".into(),
                ExecutionId: Id.clone(),
            })
        } else {
            AgentOrigin::Run(AgentRunOrigin {
                Kind: "Run".into(),
                RunId: Context.RunId.clone(),
            })
        }
    }
    fn Owns(&self, Name: &str) -> bool {
        Tools.contains(&Name) && self.Descriptions.contains_key(Name)
    }
    fn Specifications(&self, Snapshot: Option<&SessionSnapshot>) -> Vec<ToolSpec> {
        let Skill = Snapshot.is_some_and(ArmillaryServerPorts::Agents::CanDelegateSkill);
        let Defs = ArmillaryServerPorts::ProtocolDefinitions();
        Tools.iter().filter_map(|Name| {
            let Description=self.Descriptions.get(*Name)?.clone();
            let Id=json!({"type":"string","minLength":1,"maxLength":128});
            let mut Schema=match *Name {
                "AgentStart"=>Expand(&Defs["AgentStartRequest"],Defs),
                "AgentContinue"=>Expand(&Defs["AgentContinueRequest"],Defs),
                "AgentSend"=>Expand(&Defs["AgentMessageRequest"],Defs),
                Name if TeamTools.contains(&Name)=>{
                    let mut Schema=json!({"type":"object","properties":{"Team":{"type":"string","pattern":"^[A-Za-z][A-Za-z0-9_-]{0,63}$"}},"required":["Team"],"additionalProperties":false});
                    match Name {
                        "TeamCreate"=>Schema["properties"]["description"]=json!({"type":"string","maxLength":1024}),
                        "TeamSend"=>{
                            Schema["properties"]["Input"]=Defs["AgentMessageRequest"]["properties"]["Input"].clone();
                            Schema["required"]=json!(["Team","Input"]);
                        }
                        _=>Schema["properties"]["Stop"]=json!({"type":"boolean","description":"Stop the members that are working."}),
                    }
                    Schema
                }
                _=>json!({"type":"object","properties":{},"required":[],"additionalProperties":false}),
            };
            if let Some(Props)=Schema["properties"].as_object_mut(){
                Props.remove("Origin");
                if !Skill { Props.remove("Skill"); }
            }
            if let Some(Required)=Schema["required"].as_array_mut(){Required.retain(|Name|Name!="Origin");}
            if *Name!="AgentStart" && !TeamTools.contains(Name) {Schema["properties"]["AgentId"]=Id.clone();Schema["required"].as_array_mut().expect("required").push(json!("AgentId"));}
            if *Name=="AgentResult" {Schema["properties"]["ExecutionId"]=Id;Schema["properties"]["WaitMs"]=json!({"type":"integer","minimum":0,"maximum":crate::Limits::AgentWaitMs});}
            let SideEffect=if *Name=="AgentResult" {SideEffect::None}else{SideEffect::Idempotent};
            let Attributes=match *Name {
                // A result read repeats what the child already recorded.
                "AgentResult"=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Agent.Result",ArmillaryProtocol::ToolApprovalKind::Never,ArmillaryProtocol::ToolScope::Both),
                // A control keeps an idempotent record of each request under the
                // execution that issued it.
                "AgentStart"=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Agent.Start",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).SelfRecorded(),
                "AgentContinue"=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Agent.Continue",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).SelfRecorded(),
                "AgentSend"=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Agent.Send",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).SelfRecorded(),
                "TeamCreate"=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Agent.Team",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).SelfRecorded(),
                "TeamSend"=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Agent.Send",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).SelfRecorded(),
                _=>ArmillaryServerPorts::ToolAttributePolicy::Declared("Agent.Stop",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).SelfRecorded(),
            };
            Some(ToolSpec{Name:(*Name).into(),Description:Description.clone(),InputSchema:Schema.clone(),OutputSchema:json!({"type":"object"}),SideEffect,ImplementationDigest:Digest(&ArmillaryServerPorts::StableJson::ToVec(&json!({"Version":"sessionAgentTools","Schema":Schema,"Description":Description})).expect("JSON")),Attributes,Freeform:None})
        }).collect()
    }
    fn ValidateControl(
        &self,
        Call: &ToolCall,
        Snapshot: Option<&SessionSnapshot>,
    ) -> Result<ToolSpec> {
        let Spec = self
            .Specifications(Snapshot)
            .into_iter()
            .find(|Spec| Spec.Name == Call.Name)
            .ok_or_else(|| Fault::New("Tool.Unknown", "Agent tool is not registered"))?;
        let Validator = self.Capabilities.Validator(&Spec.InputSchema)?;
        Validator
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        Ok(Spec)
    }
    async fn Team(
        &self,
        Host: &Host,
        Session: &str,
        Tool: &str,
        Key: &str,
        Origin: &AgentOrigin,
        Request: TeamArguments,
    ) -> Result<Value> {
        let Team = Request.Team.as_str();
        // Each member's operation is recorded under a key of its own.
        let MemberKey =
            |Agent: &str| format!("team:{}", Digest(format!("{Key}:{Agent}").as_bytes()));
        match Tool {
            "TeamCreate" => {
                Host.Store
                    .CreateTeam(Session, Key, Team, Request.Description.as_deref())
                    .await?;
                Ok(json!({"Team":Team,"Members":[]}))
            }
            "TeamSend" => {
                Host.Store.RequireTeam(Session, Team).await?;
                let Sender = match &self.Execution {
                    Some(Execution) => Host.Store.ExecutionAgent(Execution).await?,
                    None => None,
                };
                let Message = AgentMessageRequest {
                    Input: Request.Input,
                };
                let mut Sent = vec![];
                let mut Failed = vec![];
                for Member in Host.Store.TeamMembers(Session, Team).await? {
                    if Sender.as_ref() == Some(&Member.AgentId) {
                        continue;
                    }
                    match Host
                        .Store
                        .SendAgentMessage(
                            Session,
                            &Member.AgentId,
                            &MemberKey(&Member.AgentId),
                            Origin,
                            &Message,
                        )
                        .await
                    {
                        Ok(_) => Sent.push(Member),
                        Err(Error) => Failed.push(json!({"Member":Member,"Error":Error})),
                    }
                }
                Ok(json!({"Team":Team,"Sent":Sent,"Failed":Failed}))
            }
            _ => {
                let Members = Host.Store.TeamMembers(Session, Team).await?;
                let Working: Vec<_> = Members
                    .iter()
                    .filter(|Member| {
                        Member
                            .State
                            .as_deref()
                            .is_some_and(|State| !Over.contains(&State))
                    })
                    .collect();
                if !Working.is_empty() && !Request.Stop {
                    return Err(
                        Fault::New("Agent.TeamState", "Members of the team are working")
                            .Param("Working", json!(Working)),
                    );
                }
                for Member in &Working {
                    Host.StopAgent(
                        &Caller::LocalOwner,
                        Session,
                        &Member.AgentId,
                        &MemberKey(&Member.AgentId),
                    )
                    .await?;
                }
                Host.Store.EndTeam(Session, Team).await?;
                Ok(
                    json!({"Team":Team,"Stopped":Working.iter().map(|Member| &Member.AgentId).collect::<Vec<_>>()}),
                )
            }
        }
    }
    fn ScopedCall(&self, Context: &SessionContext, Call: &ToolCall) -> ToolCall {
        // A self-recording tool commits to this execution's journal itself.
        // Its result must name the original activity, even during replay.
        if Context
            .Snapshot
            .ToolDefinitions
            .iter()
            .any(|Tool| Tool.Name == Call.Name && Tool.Attributes.SelfRecorded)
        {
            return Call.clone();
        }
        let mut Scoped = Call.clone();
        if let Some(Execution) = &self.Execution {
            Scoped.Id = format!(
                "ag_{}",
                Digest(format!("{Execution}:{}", Call.Id).as_bytes())
            );
        }
        Scoped
    }
}
fn Expand(Value: &Value, Definitions: &Value) -> Value {
    if let Some(Reference) = Value.get("$ref").and_then(Value::as_str) {
        return Expand(
            Reference
                .strip_prefix("#/$defs/")
                .and_then(|Name| Definitions.get(Name))
                .expect("Protocol reference"),
            Definitions,
        );
    }
    match Value {
        Value::Array(Value) => Value::Array(
            Value
                .iter()
                .map(|Value| Expand(Value, Definitions))
                .collect(),
        ),
        Value::Object(Value) => Value::Object(
            Value
                .iter()
                .map(|(Key, Value)| (Key.clone(), Expand(Value, Definitions)))
                .collect(),
        ),
        Value => Value.clone(),
    }
}
#[async_trait]
impl ToolHost for AgentTools {
    async fn TurnNotices(
        &self,
        Context: &SessionContext,
        Turn: u64,
        Replay: bool,
    ) -> Result<Vec<Message>> {
        match &self.Jobs {
            Some(Jobs) if self.Execution.is_none() => {
                Jobs.PhoneNotices(Context, Turn, Replay).await
            }
            _ => Ok(Vec::new()),
        }
    }

    async fn LoadSourceMemory(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        self.OwningHost()?
            .Memory
            .LoadSourceContext(Context, Messages)
            .await
    }
    async fn SourceMemoryEvidence(
        &self,
        Context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        self.OwningHost()?
            .Memory
            .SourceContextEvidence(Context)
            .await
    }
    fn WorkflowSubmission(&self, Id: &str, Workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.Inner.WorkflowSubmission(Id, Workflow)
    }
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Items = self.Inner.Describe();
        Items.extend(self.Specifications(None));
        Items
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Items = self.Inner.DescribeFor(Snapshot);
        Items.extend(self.Specifications(Some(Snapshot)));
        Items
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if self.Owns(&Call.Name) {
            self.ValidateControl(Call, None)
        } else {
            self.Inner.Validate(Call)
        }
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if self.Owns(&Call.Name) {
            ArmillaryServerPorts::Agents::Policy(&Context.Snapshot)?;
            self.ValidateControl(Call, Some(&Context.Snapshot))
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
            self.ValidateFor(Context, Call)?;
            Ok(None)
        } else {
            self.Inner
                .Prepare(Context, &self.ScopedCall(Context, Call))
                .await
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
                    "Agent.Preview",
                    "Agent control approval binds its explicit arguments",
                ));
            }
            return self.Invoke(Context, Call, Events).await;
        }
        let Scoped = self.ScopedCall(Context, Call);
        let mut Result = self
            .Inner
            .InvokePrepared(Context, &Scoped, Preview, Events)
            .await?;
        if Result.CallId != Scoped.Id || Result.Name != Call.Name {
            return Err(Fault::New(
                "Tool.ResultMismatch",
                "Tool returned another invocation identity",
            ));
        }
        Result.CallId = Call.Id.clone();
        Ok(Result)
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !self.Owns(&Call.Name) {
            return self.InvokePrepared(Context, Call, None, Events).await;
        }
        self.ValidateFor(Context, Call)?;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::New(
                "Run.Cancelled",
                "Invoking execution was cancelled",
            ));
        }
        let Host = self.OwningHost()?;
        let Key = format!("tool:{}:{}", Context.RunId, Digest(Call.Id.as_bytes()));
        let mut Args = Call.Arguments.clone();
        let Addressed = match Args.as_object_mut().expect("validated").remove("AgentId") {
            Some(Value::String(Name)) => Some(
                match Host.Store.AgentNamed(&Context.SessionId, &Name).await {
                    Ok(Id) => Id,
                    // The call below answers that there is no such Agent.
                    Err(_) => Name,
                },
            ),
            _ => None,
        };
        // Every Agent tool except AgentStart addresses an existing Agent.
        let Agent = || {
            Addressed
                .as_deref()
                .ok_or_else(|| Fault::New("Tool.InvalidArguments", "AgentId is required"))
        };
        let Origin = self.Origin(Context);
        let Result: Result<Value> = async {
            if TeamTools.contains(&Call.Name.as_str()) {
                let Team = serde_json::from_value(Args)
                    .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
                return self
                    .Team(&Host, &Context.SessionId, &Call.Name, &Key, &Origin, Team)
                    .await;
            }
            Ok(match Call.Name.as_str() {
                // A control keeps an idempotent record of each request under the
                // execution that issued it.
                "AgentStart" => {
                    Args["Origin"] = json!(Origin);
                    let Request = serde_json::from_value(Args)
                        .map_err(|Error| Fault::New("Agent.Invalid", Error.to_string()))?;
                    json!(
                        Host.StartAgentFor(
                            &Context.SessionId,
                            &Key,
                            &Request,
                            None,
                            &Context.Control.Cancel
                        )
                        .await?
                    )
                }
                "AgentContinue" => {
                    Args["Origin"] = json!(Origin);
                    let Request = serde_json::from_value(Args)
                        .map_err(|Error| Fault::New("Agent.Invalid", Error.to_string()))?;
                    json!(
                        Host.ContinueAgentFor(
                            &Context.SessionId,
                            Agent()?,
                            &Key,
                            &Request,
                            None,
                            &Context.Control.Cancel
                        )
                        .await?
                    )
                }
                "AgentSend" => json!(
                    Host.Store
                        .SendAgentMessage(
                            &Context.SessionId,
                            Agent()?,
                            &Key,
                            &Origin,
                            &serde_json::from_value(Args)
                                .map_err(|Error| Fault::New("Agent.Invalid", Error.to_string()))?
                        )
                        .await?
                ),
                "AgentStop" => json!(
                    Host.StopAgent(&Caller::LocalOwner, &Context.SessionId, Agent()?, &Key)
                        .await?
                ),
                _ => {
                    let Read: ResultArguments = serde_json::from_value(Args)
                        .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
                    let View = Host.Store.Agent(&Context.SessionId, Agent()?).await?;
                    let Execution = Read
                        .ExecutionId
                        .or_else(|| View.Execution.map(|Execution| Execution.Id))
                        .ok_or_else(|| Fault::New("Agent.NotFound", "Agent has no execution"))?;
                    json!(
                        Host.WaitAgentFor(
                            &Context.SessionId,
                            Agent()?,
                            &Execution,
                            Read.WaitMs,
                            &Context.Control.Cancel
                        )
                        .await?
                    )
                }
            })
        }
        .await;
        Ok(ToolResult {
            Skill: None,
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            IsError: Result.is_err(),
            Content: match Result {
                Ok(Value) => Value,
                Err(Error) => json!({"Error":Error}),
            },
            Artifacts: vec![],
            Receipt: None,
        })
    }
}
