use super::*;
use ArmillaryCore::Inputs::Sleep;
use ArmillaryCore::{Digest, EventSink, ToolSpec};
use async_trait::async_trait;

pub(crate) struct CronTools {
    pub Inner: Arc<Jobs::JobTools>,
    pub Store: Store,
    pub Config: Option<SessionCronConfig>,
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
            Name: Sleep.into(),
            Description: "Wait up to 60 seconds, until this Session receives pending input, or until a Job of this Session reaches a terminal state. The result names the Jobs; their notices follow the tool round, as later inputs can.".into(),
            InputSchema: json!({"type":"object","properties":{"Seconds":{"type":"integer","minimum":1,"maximum":60}},"required":["Seconds"],"additionalProperties":false}),
            OutputSchema: json!({"type":"object","properties":{"Reason":{"enum":["Input","Job","Elapsed"]},"JobIds":{"type":"array","items":{"type":"string"}}},"required":["Reason"],"additionalProperties":false}),
            SideEffect: SideEffect::None,
            ImplementationDigest: Digest(b"session-input-job-sleep"),
            Attributes: ArmillaryCore::ToolAttributePolicy::Declared("Session.Sleep", ToolApprovalKind::Never, ToolScope::Main),
        }];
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
            let ImplementationDigest=Digest(&ArmillaryCore::StableJson::ToVec(&json!({"Version":"sessionCronTools","Schema":Schema,"Description":Description,"Tzdb":ArmillaryCore::Calendar::TzdbVersion})).expect("JSON"));
            let Attributes=match Name {
                "CronCreate"=>ArmillaryCore::ToolAttributePolicy::AlwaysApproved("Cron.Create","Permission.CronApproval",ArmillaryProtocol::ToolScope::Main),
                "CronList"=>ArmillaryCore::ToolAttributePolicy::Declared("Cron.List",ArmillaryProtocol::ToolApprovalKind::Never,ArmillaryProtocol::ToolScope::Main),
                _=>ArmillaryCore::ToolAttributePolicy::Declared("Cron.Delete",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Main),
            };
            ToolSpec{Name:Name.into(),Description,InputSchema:Schema,OutputSchema:json!({"type":"object"}),SideEffect:if Name=="CronList" {SideEffect::None}else{SideEffect::Idempotent},ImplementationDigest,Attributes}
        }));
        Specs
    }
    fn Owns(&self, Name: &str) -> bool {
        Name == Sleep
            || (self.Config.is_some() && matches!(Name, "CronCreate" | "CronList" | "CronDelete"))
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
        self.ValidateCron(Call)?;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::New(
                "Cron.OwnerInactive",
                "Invoking Run was cancelled",
            ));
        }
        let Result=match Call.Name.as_str() {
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
