use super::*;
use ArmillaryCore::{EventSink, ToolSpec, digest};
use async_trait::async_trait;
use std::sync::{OnceLock, Weak};

pub(crate) struct AgentTools {
    pub inner: Arc<Memory::MemoryTools>,
    descriptions: BTreeMap<String, String>,
    pub host: Arc<OnceLock<Weak<Host>>>,
    execution: Option<String>,
}
/// Arguments of the team tools besides the team.
#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct TeamArguments {
    team: String,
    description: Option<String>,
    input: String,
    stop: bool,
}
/// The states of an execution that is over.
const OVER: [&str; 3] = ["completed", "failed", "cancelled"];

/// Arguments of AgentResult besides the addressed Agent; a read that states no
/// wait returns the current state at once.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResultArguments {
    executionId: Option<String>,
    #[serde(default)]
    waitMs: u64,
}
impl std::ops::Deref for AgentTools {
    type Target = Memory::MemoryTools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl AgentTools {
    fn owningHost(&self) -> Result<Arc<Host>> {
        self.host
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Fault::new("server.stopping", "Agent Host is unavailable"))
    }
    pub fn new(
        inner: Arc<Memory::MemoryTools>,
        descriptions: BTreeMap<String, String>,
    ) -> Result<Self> {
        if inner
            .describe()
            .iter()
            .any(|toolSpec| TOOLS.contains(&toolSpec.name.as_str()))
        {
            return Err(Fault::new(
                "tool.duplicate",
                "Worker duplicates reserved Agent tool",
            ));
        }
        Ok(Self {
            inner,
            descriptions,
            host: Arc::new(OnceLock::new()),
            execution: None,
        })
    }
    pub fn scoped(&self, execution: &str) -> Self {
        Self {
            inner: self.inner.clone(),
            descriptions: self.descriptions.clone(),
            host: self.host.clone(),
            execution: Some(execution.into()),
        }
    }
    fn origin(&self, context: &SessionContext) -> AgentOrigin {
        if let Some(id) = &self.execution {
            AgentOrigin::Execution(AgentExecutionOrigin {
                kind: "execution".into(),
                executionId: id.clone(),
            })
        } else {
            AgentOrigin::Run(AgentRunOrigin {
                kind: "run".into(),
                runId: context.runId.clone(),
            })
        }
    }
    fn owns(&self, name: &str) -> bool {
        TOOLS.contains(&name) && self.descriptions.contains_key(name)
    }
    fn specifications(&self, snapshot: Option<&SessionSnapshot>) -> Vec<ToolSpec> {
        let skill = snapshot.is_some_and(ArmillaryCore::Agents::canDelegateSkill);
        let defs: Value = serde_json::from_str(ArmillaryProtocol::ProtocolSchema).expect("Protocol");
        TOOLS.iter().filter_map(|name| {
            let description=self.descriptions.get(*name)?.clone();
            let id=json!({"type":"string","minLength":1,"maxLength":128});
            let mut schema=match *name {
                "AgentStart"=>expand(&defs["$defs"]["AgentStartRequest"],&defs),
                "AgentContinue"=>expand(&defs["$defs"]["AgentContinueRequest"],&defs),
                "AgentSend"=>expand(&defs["$defs"]["AgentMessageRequest"],&defs),
                name if TEAM_TOOLS.contains(&name)=>{
                    let mut schema=json!({"type":"object","properties":{"team":{"type":"string","pattern":"^[A-Za-z][A-Za-z0-9_-]{0,63}$"}},"required":["team"],"additionalProperties":false});
                    match name {
                        "TeamCreate"=>schema["properties"]["description"]=json!({"type":"string","maxLength":1024}),
                        "TeamSend"=>{
                            schema["properties"]["input"]=defs["$defs"]["AgentMessageRequest"]["properties"]["input"].clone();
                            schema["required"]=json!(["team","input"]);
                        }
                        _=>schema["properties"]["stop"]=json!({"type":"boolean","description":"Stop the members that are working."}),
                    }
                    schema
                }
                _=>json!({"type":"object","properties":{},"required":[],"additionalProperties":false}),
            };
            if let Some(props)=schema["properties"].as_object_mut(){
                props.remove("origin");
                if !skill { props.remove("skill"); }
            }
            if let Some(required)=schema["required"].as_array_mut(){required.retain(|name|name!="origin");}
            if *name!="AgentStart" && !TEAM_TOOLS.contains(name) {schema["properties"]["agentId"]=id.clone();schema["required"].as_array_mut().expect("required").push(json!("agentId"));}
            if *name=="AgentResult" {schema["properties"]["executionId"]=id;schema["properties"]["waitMs"]=json!({"type":"integer","minimum":0,"maximum":crate::Limits::AGENT_WAIT_MS});}
            let sideEffect=if *name=="AgentResult" {SideEffect::None}else{SideEffect::Idempotent};
            let attributes=match *name {
                // A result read repeats what the child already recorded.
                "AgentResult"=>ArmillaryCore::ToolAttributePolicy::declared("agent.result",ArmillaryProtocol::ToolApprovalKind::Never,ArmillaryProtocol::ToolScope::Both).uncaptured(),
                // A control keeps an idempotent record of each request under the
                // execution that issued it.
                "AgentStart"=>ArmillaryCore::ToolAttributePolicy::declared("agent.start",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).selfRecorded(),
                "AgentContinue"=>ArmillaryCore::ToolAttributePolicy::declared("agent.continue",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).selfRecorded(),
                "AgentSend"=>ArmillaryCore::ToolAttributePolicy::declared("agent.send",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).selfRecorded(),
                "TeamCreate"=>ArmillaryCore::ToolAttributePolicy::declared("agent.team",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).selfRecorded(),
                "TeamSend"=>ArmillaryCore::ToolAttributePolicy::declared("agent.send",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).selfRecorded(),
                _=>ArmillaryCore::ToolAttributePolicy::declared("agent.stop",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both).selfRecorded(),
            };
            Some(ToolSpec{name:(*name).into(),description:description.clone(),inputSchema:schema.clone(),outputSchema:json!({"type":"object"}),sideEffect,implementationDigest:digest(&ArmillaryCore::StableJson::toVec(&json!({"version":"sessionAgentTools","schema":schema,"description":description})).expect("JSON")),attributes})
        }).collect()
    }
    fn validateControl(
        &self,
        call: &ToolCall,
        snapshot: Option<&SessionSnapshot>,
    ) -> Result<ToolSpec> {
        let spec = self
            .specifications(snapshot)
            .into_iter()
            .find(|spec| spec.name == call.name)
            .ok_or_else(|| Fault::new("tool.unknown", "Agent tool is not registered"))?;
        let validator = self.capabilities.validator(&spec.inputSchema)?;
        validator
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        Ok(spec)
    }
    async fn team(
        &self,
        host: &Host,
        session: &str,
        tool: &str,
        key: &str,
        origin: &AgentOrigin,
        request: TeamArguments,
    ) -> Result<Value> {
        let team = request.team.as_str();
        // Each member's operation is recorded under a key of its own.
        let memberKey =
            |agent: &str| format!("team:{}", digest(format!("{key}:{agent}").as_bytes()));
        match tool {
            "TeamCreate" => {
                host.store
                    .createTeam(session, key, team, request.description.as_deref())
                    .await?;
                Ok(json!({"team":team,"members":[]}))
            }
            "TeamSend" => {
                host.store.requireTeam(session, team).await?;
                let sender = match &self.execution {
                    Some(execution) => host.store.executionAgent(execution).await?,
                    None => None,
                };
                let message = AgentMessageRequest {
                    input: request.input,
                };
                let mut sent = vec![];
                let mut failed = vec![];
                for member in host.store.teamMembers(session, team).await? {
                    if sender.as_ref() == Some(&member.agentId) {
                        continue;
                    }
                    match host
                        .store
                        .sendAgentMessage(
                            session,
                            &member.agentId,
                            &memberKey(&member.agentId),
                            origin,
                            &message,
                        )
                        .await
                    {
                        Ok(_) => sent.push(member),
                        Err(error) => failed.push(json!({"member":member,"error":error})),
                    }
                }
                Ok(json!({"team":team,"sent":sent,"failed":failed}))
            }
            _ => {
                let members = host.store.teamMembers(session, team).await?;
                let working: Vec<_> = members
                    .iter()
                    .filter(|member| {
                        member
                            .state
                            .as_deref()
                            .is_some_and(|state| !OVER.contains(&state))
                    })
                    .collect();
                if !working.is_empty() && !request.stop {
                    return Err(
                        Fault::new("agent.teamState", "Members of the team are working")
                            .param("working", json!(working)),
                    );
                }
                for member in &working {
                    host.stopAgent(
                        &Caller::LocalOwner,
                        session,
                        &member.agentId,
                        &memberKey(&member.agentId),
                    )
                    .await?;
                }
                host.store.endTeam(session, team).await?;
                Ok(
                    json!({"team":team,"stopped":working.iter().map(|member| &member.agentId).collect::<Vec<_>>()}),
                )
            }
        }
    }
    fn scopedCall(&self, call: &ToolCall) -> ToolCall {
        let mut scoped = call.clone();
        if let Some(execution) = &self.execution {
            scoped.id = format!(
                "ag_{}",
                digest(format!("{execution}:{}", call.id).as_bytes())
            );
        }
        scoped
    }
}
fn expand(value: &Value, root: &Value) -> Value {
    if let Some(reference) = value.get("$ref").and_then(Value::as_str) {
        return expand(
            root.pointer(&reference[1..]).expect("Protocol reference"),
            root,
        );
    }
    match value {
        Value::Array(value) => {
            Value::Array(value.iter().map(|value| expand(value, root)).collect())
        }
        Value::Object(value) => Value::Object(
            value
                .iter()
                .map(|(key, value)| (key.clone(), expand(value, root)))
                .collect(),
        ),
        value => value.clone(),
    }
}
#[async_trait]
impl ToolHost for AgentTools {
    async fn loadSourceMemory(
        &self,
        context: &SessionContext,
        messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        self.owningHost()?
            .loadSourceContext(context, messages)
            .await
    }
    async fn sourceMemoryEvidence(
        &self,
        context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        self.owningHost()?.sourceContextEvidence(context).await
    }
    async fn loadMemory(&self, context: &SessionContext) -> Result<Option<MemoryContext>> {
        self.inner.loadMemory(context).await
    }
    fn workflowSubmission(&self, id: &str, workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.inner.workflowSubmission(id, workflow)
    }
    fn describe(&self) -> Vec<ToolSpec> {
        let mut items = self.inner.describe();
        items.extend(self.specifications(None));
        items
    }
    fn describeFor(&self, snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut items = self.inner.describeFor(snapshot);
        items.extend(self.specifications(Some(snapshot)));
        items
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if self.owns(&call.name) {
            self.validateControl(call, None)
        } else {
            self.inner.validate(call)
        }
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if self.owns(&call.name) {
            ArmillaryCore::Agents::policy(&context.snapshot)?;
            self.validateControl(call, Some(&context.snapshot))
        } else {
            self.inner.validateFor(context, call)
        }
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if self.owns(&call.name) {
            self.validateFor(context, call)?;
            Ok(None)
        } else {
            self.inner.prepare(context, &self.scopedCall(call)).await
        }
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if self.owns(&call.name) {
            if preview.is_some() {
                return Err(Fault::new(
                    "agent.preview",
                    "Agent control approval binds its explicit arguments",
                ));
            }
            return self.invoke(context, call, events).await;
        }
        let scoped = self.scopedCall(call);
        let mut result = self
            .inner
            .invokePrepared(context, &scoped, preview, events)
            .await?;
        if result.callId != scoped.id || result.name != call.name {
            return Err(Fault::new(
                "tool.resultMismatch",
                "Tool returned another invocation identity",
            ));
        }
        result.callId = call.id.clone();
        Ok(result)
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !self.owns(&call.name) {
            return self.invokePrepared(context, call, None, events).await;
        }
        self.validateFor(context, call)?;
        if context.control.cancel.is_cancelled() {
            return Err(Fault::new(
                "run.cancelled",
                "Invoking execution was cancelled",
            ));
        }
        let host = self.owningHost()?;
        let key = format!("tool:{}:{}", context.runId, digest(call.id.as_bytes()));
        let mut args = call.arguments.clone();
        let addressed = match args.as_object_mut().expect("validated").remove("agentId") {
            Some(Value::String(name)) => Some(
                match host.store.agentNamed(&context.sessionId, &name).await {
                    Ok(id) => id,
                    // The call below answers that there is no such Agent.
                    Err(_) => name,
                },
            ),
            _ => None,
        };
        // Every Agent tool except AgentStart addresses an existing Agent.
        let agent = || {
            addressed
                .as_deref()
                .ok_or_else(|| Fault::new("tool.invalidArguments", "agentId is required"))
        };
        let origin = self.origin(context);
        let result: Result<Value> = async {
            if TEAM_TOOLS.contains(&call.name.as_str()) {
                let team = serde_json::from_value(args)
                    .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
                return self
                    .team(&host, &context.sessionId, &call.name, &key, &origin, team)
                    .await;
            }
            Ok(match call.name.as_str() {
                // A control keeps an idempotent record of each request under the
                // execution that issued it.
                "AgentStart" => {
                    args["origin"] = json!(origin);
                    let request = serde_json::from_value(args)
                        .map_err(|error| Fault::new("agent.invalid", error.to_string()))?;
                    json!(
                        host.startAgentFor(
                            &context.sessionId,
                            &key,
                            &request,
                            None,
                            &context.control.cancel
                        )
                        .await?
                    )
                }
                "AgentContinue" => {
                    args["origin"] = json!(origin);
                    let request = serde_json::from_value(args)
                        .map_err(|error| Fault::new("agent.invalid", error.to_string()))?;
                    json!(
                        host.continueAgentFor(
                            &context.sessionId,
                            agent()?,
                            &key,
                            &request,
                            None,
                            &context.control.cancel
                        )
                        .await?
                    )
                }
                "AgentSend" => json!(
                    host.store
                        .sendAgentMessage(
                            &context.sessionId,
                            agent()?,
                            &key,
                            &origin,
                            &serde_json::from_value(args)
                                .map_err(|error| Fault::new("agent.invalid", error.to_string()))?
                        )
                        .await?
                ),
                "AgentStop" => json!(
                    host.stopAgent(&Caller::LocalOwner, &context.sessionId, agent()?, &key)
                        .await?
                ),
                _ => {
                    let read: ResultArguments = serde_json::from_value(args)
                        .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
                    let view = host.store.agent(&context.sessionId, agent()?).await?;
                    let execution = read
                        .executionId
                        .or_else(|| view.execution.map(|execution| execution.id))
                        .ok_or_else(|| Fault::new("agent.notFound", "Agent has no execution"))?;
                    json!(
                        host.waitAgentFor(
                            &context.sessionId,
                            agent()?,
                            &execution,
                            read.waitMs,
                            &context.control.cancel
                        )
                        .await?
                    )
                }
            })
        }
        .await;
        Ok(ToolResult {
            skill: None,
            callId: call.id.clone(),
            name: call.name.clone(),
            isError: result.is_err(),
            content: match result {
                Ok(value) => value,
                Err(error) => json!({"error":error}),
            },
            artifacts: vec![],
            receipt: None,
        })
    }
}
