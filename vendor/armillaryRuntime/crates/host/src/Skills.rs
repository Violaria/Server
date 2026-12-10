//! Session-pinned model skill discovery and invocation. No filesystem auto-discovery.
//! The same host serves `TaskMemo`, the Session's task memo, and the tools a
//! person answers.
use crate::*;
use ArmillaryCore::{EventSink, ToolSpec, digest, Skills};
use async_trait::async_trait;
/// The one tool this host provides.
const TOOL: &str = "Skill";
/// Whether `name` is one of this host's tools.
pub(crate) fn owns(name: &str) -> bool {
    name == TOOL || name == TaskMemoService::TOOL || ArmillaryCore::Dialogue::personal(name)
}
pub(crate) struct SkillTools {
    pub inner: Arc<Crons::CronTools>,
    description: Option<String>,
    memoDescription: Option<String>,
}
impl std::ops::Deref for SkillTools {
    type Target = Crons::CronTools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl SkillTools {
    /// Takes this host's description from the configured tool descriptions.
    pub fn new(
        inner: Arc<Crons::CronTools>,
        descriptions: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let description = descriptions.get(TOOL).cloned();
        if description.is_some() && inner.describe().iter().any(|spec| spec.name == TOOL) {
            return Err(Fault::new("tool.duplicate", "Worker duplicates Skill"));
        }
        let memoDescription = descriptions.get(TaskMemoService::TOOL).cloned();
        if memoDescription.is_some()
            && inner
                .describe()
                .iter()
                .any(|spec| spec.name == TaskMemoService::TOOL)
        {
            return Err(Fault::new("tool.duplicate", "Worker duplicates TaskMemo"));
        }
        Ok(Self {
            inner,
            description,
            memoDescription,
        })
    }
    /// The tool as a Session that pins model-invocable skills sees it, or,
    /// without a snapshot, as this Host configures it for every Session.
    fn spec(&self, snapshot: Option<&SessionSnapshot>) -> Option<ToolSpec> {
        let description = self.description.as_ref()?;
        let skills: BTreeMap<_, _> = match snapshot {
            Some(snapshot) => snapshot
                .skillDefinitions
                .as_ref()?
                .iter()
                .filter(|(_, skill)| Skills::modelInvocable(skill))
                .collect(),
            None => BTreeMap::new(),
        };
        if snapshot.is_some() && skills.is_empty() {
            return None;
        }
        let description = match snapshot {
            Some(_) => {
                let catalog:Vec<_>=skills.iter().map(|(alias,skill)|json!({"skill":alias,"description":skill.description,"argumentHint":skill.argumentHint})).collect();
                format!(
                    "{}\n\n{}",
                    description,
                    ArmillaryCore::StableJson::toString(&catalog).expect("JSON")
                )
            }
            None => description.clone(),
        };
        let schema=serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("JSON")["$defs"]["SkillInvocation"].clone();
        let implementationDigest=digest(&ArmillaryCore::StableJson::toVec(&json!({"version":"inlineSkills","description":description,"schema":schema,"skills":skills})).expect("JSON"));
        Some(ToolSpec {
            name: "Skill".into(),
            description,
            inputSchema: schema,
            outputSchema: json!({"type":"object"}),
            sideEffect: SideEffect::None,
            implementationDigest,
            attributes: ArmillaryCore::ToolAttributePolicy::declared(
                "skill",
                ArmillaryProtocol::ToolApprovalKind::Effect,
                ArmillaryProtocol::ToolScope::Main,
            ),
        })
    }
    fn memoSpec(&self, call: &ToolCall) -> Result<ToolSpec> {
        let description = self
            .memoDescription
            .as_deref()
            .ok_or_else(|| Fault::new("tool.unavailable", "This Host has no task memo"))?;
        ArmillaryProtocol::ValidateDocument("TaskMemoInput", &call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error))?;
        Ok(TaskMemoService::spec(description))
    }
    fn validateSkill(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        let spec = self.spec(Some(&context.snapshot)).ok_or_else(|| {
            Fault::new(
                "skill.unavailable",
                "No model-invocable skills are configured",
            )
        })?;
        ArmillaryProtocol::ValidateDocument("SkillInvocation", &call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error))?;
        Ok(spec)
    }
}
#[async_trait]
impl ToolHost for SkillTools {
    fn workflowSubmission(&self, id: &str, workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.inner.workflowSubmission(id, workflow)
    }
    fn describe(&self) -> Vec<ToolSpec> {
        let mut tools = self.inner.describe();
        tools.extend(self.spec(None));
        tools.extend(self.memoDescription.as_deref().map(TaskMemoService::spec));
        tools.extend(Dialogue::specs());
        tools
    }
    fn describeFor(&self, snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut tools = self.inner.describeFor(snapshot);
        tools.extend(self.spec(Some(snapshot)));
        tools.extend(self.memoDescription.as_deref().map(TaskMemoService::spec));
        tools.extend(Dialogue::specs());
        tools
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if call.name == TaskMemoService::TOOL {
            return self.memoSpec(call);
        }
        if ArmillaryCore::Dialogue::personal(&call.name) {
            return Dialogue::validate(call);
        }
        if call.name == "Skill" {
            Err(Fault::new(
                "skill.context",
                "Skill requires a Session snapshot",
            ))
        } else {
            self.inner.validate(call)
        }
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if call.name == TaskMemoService::TOOL {
            return self.memoSpec(call);
        }
        if ArmillaryCore::Dialogue::personal(&call.name) {
            return Dialogue::validate(call);
        }
        if call.name == "Skill" {
            self.validateSkill(context, call)
        } else {
            self.inner.validateFor(context, call)
        }
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if call.name == TaskMemoService::TOOL {
            self.memoSpec(call)?;
            Ok(None)
        } else if ArmillaryCore::Dialogue::personal(&call.name) {
            Dialogue::validate(call)?;
            Ok(None)
        } else if call.name == "Skill" {
            self.validateSkill(context, call)?;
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
        if (call.name == TaskMemoService::TOOL || ArmillaryCore::Dialogue::personal(&call.name))
            && preview.is_none()
        {
            return self.invoke(context, call, events).await;
        }
        if call.name != "Skill" {
            return self
                .inner
                .invokePrepared(context, call, preview, events)
                .await;
        }
        if preview.is_some() {
            return Err(Fault::new(
                "tool.invalidPreview",
                "Skill uses its explicit arguments for approval",
            ));
        }
        self.invoke(context, call, events).await
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if call.name == TaskMemoService::TOOL {
            self.memoSpec(call)?;
            return TaskMemoService::invoke(&self.inner.store, context, call).await;
        }
        if ArmillaryCore::Dialogue::personal(&call.name) {
            return Dialogue::invoke(&self.inner.store, context, call).await;
        }
        if call.name != "Skill" {
            return self.inner.invoke(context, call, events).await;
        }
        self.validateSkill(context, call)?;
        let input: SkillInvocation = serde_json::from_value(call.arguments.clone())
            .map_err(|error| Fault::new("skill.arguments", error.to_string()))?;
        let alias = input
            .skill
            .trim()
            .strip_prefix('/')
            // A Skill may be named with or without its leading slash.
            .unwrap_or(input.skill.trim());
        let skill = context
            .snapshot
            .skillDefinitions
            .as_ref()
            .and_then(|skills| skills.get(alias))
            .filter(|skills| Skills::modelInvocable(skills))
            .ok_or_else(|| {
                Fault::new(
                    "skill.notFound",
                    "Skill is not model-invocable in this Session",
                )
            })?;
        let expansion = Skills::expand(
            alias,
            skill,
            Skills::commandArguments(input.args.as_deref()),
            &context.sessionId,
        )?;
        Ok(ToolResult {
            callId: call.id.clone(),
            name: call.name.clone(),
            content: json!({"success":true,"commandName":alias,"reference":expansion.reference}),
            isError: false,
            artifacts: vec![],
            receipt: None,
            skill: Some(expansion),
        })
    }
}
