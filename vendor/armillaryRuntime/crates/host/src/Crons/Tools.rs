use super::*;
use ArmillaryCore::Inputs::SLEEP;
use ArmillaryCore::{EventSink, ToolSpec, digest};
use async_trait::async_trait;

pub(crate) struct CronTools {
    pub inner: Arc<Jobs::JobTools>,
    pub store: Store,
    pub config: Option<SessionCronConfig>,
}
impl std::ops::Deref for CronTools {
    type Target = Jobs::JobTools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl CronTools {
    fn specifications(&self) -> Vec<ToolSpec> {
        let mut specs = vec![ToolSpec {
            name: SLEEP.into(),
            description: "Wait up to 60 seconds or until this Session receives pending input. After the tool round, later inputs can also be delivered.".into(),
            inputSchema: json!({"type":"object","properties":{"seconds":{"type":"integer","minimum":1,"maximum":60}},"required":["seconds"],"additionalProperties":false}),
            outputSchema: json!({"type":"object","properties":{"reason":{"enum":["input","elapsed"]}},"required":["reason"],"additionalProperties":false}),
            sideEffect: SideEffect::None,
            implementationDigest: digest(b"session-input-sleep"),
            attributes: ArmillaryCore::ToolAttributePolicy::declared("session.sleep", ToolApprovalKind::Never, ToolScope::Main),
        }];
        let Some(config) = &self.config else {
            return specs;
        };
        let mut create = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("Protocol JSON")["$defs"]["SessionCronRequest"]
            .clone();
        create["properties"]["skill"] = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("JSON")["$defs"]["SkillInvocation"]
            .clone();
        specs.extend(["CronCreate","CronList","CronDelete"].into_iter().map(|name| {
            let schema=match name {"CronCreate"=>create.clone(),"CronDelete"=>json!({"type":"object","properties":{"id":{"type":"string","minLength":1,"maxLength":128}},"required":["id"],"additionalProperties":false}),_=>json!({"type":"object","properties":{},"required":[],"additionalProperties":false})};
            let description=config.descriptions[name].clone();
            let implementationDigest=digest(&ArmillaryCore::StableJson::toVec(&json!({"version":"sessionCronTools","schema":schema,"description":description,"tzdb":ArmillaryCore::Calendar::TZDB_VERSION})).expect("JSON"));
            let attributes=match name {
                "CronCreate"=>ArmillaryCore::ToolAttributePolicy::alwaysApproved("cron.create","permission.cronApproval",ArmillaryProtocol::ToolScope::Main),
                "CronList"=>ArmillaryCore::ToolAttributePolicy::declared("cron.list",ArmillaryProtocol::ToolApprovalKind::Never,ArmillaryProtocol::ToolScope::Main),
                _=>ArmillaryCore::ToolAttributePolicy::declared("cron.delete",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Main),
            };
            ToolSpec{name:name.into(),description,inputSchema:schema,outputSchema:json!({"type":"object"}),sideEffect:if name=="CronList" {SideEffect::None}else{SideEffect::Idempotent},implementationDigest,attributes}
        }));
        specs
    }
    fn owns(&self, name: &str) -> bool {
        name == SLEEP
            || (self.config.is_some() && matches!(name, "CronCreate" | "CronList" | "CronDelete"))
    }
    async fn sleep(&self, context: &SessionContext, seconds: u64) -> Result<Value> {
        let mut subscription = self.store.subscribe(Topic::SessionInputs).await?;
        let wake = async {
            loop {
                if !self
                    .store
                    .inputs(&context.sessionId)
                    .await?
                    .pending
                    .is_empty()
                {
                    return Ok::<_, Fault>(json!({"reason":"input"}));
                }
                subscription.changed().await;
            }
        };
        tokio::select! {
            biased;
            _ = context.control.cancel.cancelled() => Err(Fault::cancelled()),
            result = wake => result,
            _ = tokio::time::sleep(Duration::from_secs(seconds)) => Ok(json!({"reason":"elapsed"})),
        }
    }
    fn validateCron(&self, call: &ToolCall) -> Result<ToolSpec> {
        let spec = self
            .specifications()
            .into_iter()
            .find(|spec| spec.name == call.name)
            .ok_or_else(|| Fault::new("cron.unavailable", "Cron tools are not configured"))?;
        self.capabilities
            .validator(&spec.inputSchema)?
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        Ok(spec)
    }
}
#[async_trait]
impl ToolHost for CronTools {
    fn workflowSubmission(&self, id: &str, workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.inner.workflowSubmission(id, workflow)
    }
    fn describe(&self) -> Vec<ToolSpec> {
        let mut specs = self.inner.describe();
        specs.extend(self.specifications());
        specs
    }
    fn describeFor(&self, snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut specs = self.inner.describeFor(snapshot);
        specs.extend(self.specifications());
        specs
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if self.owns(&call.name) {
            self.validateCron(call)
        } else {
            self.inner.validate(call)
        }
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if self.owns(&call.name) {
            self.validateCron(call)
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
            self.validateCron(call)?;
            Ok(None)
        } else {
            self.inner.prepare(context, call).await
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
                    "tool.invalidPreview",
                    "Cron tools use their explicit arguments for approval",
                ));
            }
            self.invoke(context, call, events).await
        } else {
            self.inner
                .invokePrepared(context, call, preview, events)
                .await
        }
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !self.owns(&call.name) {
            return self.inner.invoke(context, call, events).await;
        }
        self.validateCron(call)?;
        if context.control.cancel.is_cancelled() {
            return Err(Fault::new(
                "cron.ownerInactive",
                "Invoking Run was cancelled",
            ));
        }
        let result=match call.name.as_str() {
            SLEEP=>self.sleep(context,call.arguments["seconds"].as_u64().expect("validated")).await,
            "CronCreate"=>{
                let request:SessionCronRequest=serde_json::from_value(call.arguments.clone()).map_err(|error|Fault::new("cron.request",error.to_string()))?;
                let key=format!("tool:{}:{}",context.runId,digest(call.id.as_bytes()));
                self.store.createCron(&context.sessionId,&key,&request,nowMs()?,Some(&context.runId)).await.map(|view|json!(view))
            },
            "CronDelete"=>self.store.deleteCron(&context.sessionId,call.arguments["id"].as_str().expect("validated"),Some(&context.runId)).await.map(|view|json!(view)),
            _=>self.store.crons(&context.sessionId).await.map(|page|{
                // Keep model observation bounded; operators can retrieve the full prompt by ID.
                let jobs:Vec<_>=page.items.iter().map(|task|json!({"id":task.id,"cron":task.request.cron,"timezone":task.request.timezone,"prompt":task.request.prompt.chars().take(160).collect::<String>(),"state":task.state,"recurring":task.recurring,"durable":task.durable,"nextDueUnixMs":task.nextDueUnixMs})).collect();json!({"jobs":jobs})
            }),
        };
        Ok(ToolResult {
            skill: None,
            callId: call.id.clone(),
            name: call.name.clone(),
            isError: result.is_err(),
            content: match result {
                Ok(value) => value,
                Err(error) => json!(error),
            },
            artifacts: vec![],
            receipt: None,
        })
    }
}
