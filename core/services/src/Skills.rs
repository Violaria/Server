//! Session-pinned model skill discovery and invocation. No filesystem auto-discovery.
//! The same host serves `TaskMemo`, the Session's task memo, and the tools a
//! person answers.
use crate::*;
use ArmillaryServerPorts::{Digest, EventSink, Skills, ToolSpec};
use async_trait::async_trait;
/// The one tool this host provides.
const Tool: &str = "Skill";
/// Whether `name` is one of this host's tools.
pub(crate) fn Owns(Name: &str) -> bool {
    Name == Tool || Name == TaskMemoService::Tool || ArmillaryServerPorts::Dialogue::Personal(Name)
}
pub(crate) struct SkillTools {
    pub Inner: Arc<Crons::CronTools>,
    Description: Option<String>,
    MemoDescription: Option<String>,
}
impl std::ops::Deref for SkillTools {
    type Target = Crons::CronTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
impl SkillTools {
    /// Takes this host's description from the configured tool descriptions.
    pub fn New(
        Inner: Arc<Crons::CronTools>,
        Descriptions: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let Description = Descriptions.get(Tool).cloned();
        if Description.is_some() && Inner.Describe().iter().any(|Spec| Spec.Name == Tool) {
            return Err(Fault::New("Tool.Duplicate", "Worker duplicates Skill"));
        }
        let MemoDescription = Descriptions.get(TaskMemoService::Tool).cloned();
        if MemoDescription.is_some()
            && Inner
                .Describe()
                .iter()
                .any(|Spec| Spec.Name == TaskMemoService::Tool)
        {
            return Err(Fault::New("Tool.Duplicate", "Worker duplicates TaskMemo"));
        }
        Ok(Self {
            Inner,
            Description,
            MemoDescription,
        })
    }
    /// The tool as a Session that pins model-invocable skills sees it, or,
    /// without a snapshot, as this Host configures it for every Session.
    fn Spec(&self, Snapshot: Option<&SessionSnapshot>) -> Option<ToolSpec> {
        let Description = self.Description.as_ref()?;
        let Skills: BTreeMap<_, _> = match Snapshot {
            Some(Snapshot) => Snapshot
                .SkillDefinitions
                .as_ref()?
                .iter()
                .filter(|(_, Skill)| Skills::ModelInvocable(Skill))
                .collect(),
            None => BTreeMap::new(),
        };
        if Snapshot.is_some() && Skills.is_empty() {
            return None;
        }
        let Description = match Snapshot {
            Some(_) => {
                let Catalog:Vec<_>=Skills.iter().map(|(Alias,Skill)|json!({"Skill":Alias,"Description":Skill.Description,"ArgumentHint":Skill.ArgumentHint})).collect();
                format!(
                    "{}\n\n{}",
                    Description,
                    ArmillaryServerPorts::StableJson::ToString(&Catalog).expect("JSON")
                )
            }
            None => Description.clone(),
        };
        let Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("JSON")["$defs"]["SkillInvocation"]
            .clone();
        let ImplementationDigest=Digest(&ArmillaryServerPorts::StableJson::ToVec(&json!({"Version":"inlineSkills","Description":Description,"Schema":Schema,"Skills":Skills})).expect("JSON"));
        Some(ToolSpec {
            Freeform: None,
            Name: "Skill".into(),
            Description,
            InputSchema: Schema,
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::None,
            ImplementationDigest,
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                "Skill",
                ArmillaryProtocol::ToolApprovalKind::Effect,
                ArmillaryProtocol::ToolScope::Main,
            ),
        })
    }
    fn MemoSpec(&self, Call: &ToolCall) -> Result<ToolSpec> {
        let Description = self
            .MemoDescription
            .as_deref()
            .ok_or_else(|| Fault::New("Tool.Unavailable", "This Host has no task memo"))?;
        ArmillaryProtocol::ValidateDocument("TaskMemoInput", &Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error))?;
        Ok(TaskMemoService::Spec(Description))
    }
    fn ValidateSkill(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        let Spec = self.Spec(Some(&Context.Snapshot)).ok_or_else(|| {
            Fault::New(
                "Skill.Unavailable",
                "No model-invocable skills are configured",
            )
        })?;
        ArmillaryProtocol::ValidateDocument("SkillInvocation", &Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error))?;
        Ok(Spec)
    }
}
#[async_trait]
impl ToolHost for SkillTools {
    fn WorkflowSubmission(&self, Id: &str, Workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.Inner.WorkflowSubmission(Id, Workflow)
    }
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.Describe();
        Tools.extend(self.Spec(None));
        Tools.extend(self.MemoDescription.as_deref().map(TaskMemoService::Spec));
        Tools.extend(Dialogue::Specs());
        Tools
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.DescribeFor(Snapshot);
        Tools.extend(self.Spec(Some(Snapshot)));
        Tools.extend(self.MemoDescription.as_deref().map(TaskMemoService::Spec));
        Tools.extend(Dialogue::Specs());
        Tools
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if Call.Name == TaskMemoService::Tool {
            return self.MemoSpec(Call);
        }
        if ArmillaryServerPorts::Dialogue::Personal(&Call.Name) {
            return Dialogue::Validate(Call);
        }
        if Call.Name == "Skill" {
            Err(Fault::New(
                "Skill.Context",
                "Skill requires a Session snapshot",
            ))
        } else {
            self.Inner.Validate(Call)
        }
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if Call.Name == TaskMemoService::Tool {
            return self.MemoSpec(Call);
        }
        if ArmillaryServerPorts::Dialogue::Personal(&Call.Name) {
            return Dialogue::Validate(Call);
        }
        if Call.Name == "Skill" {
            self.ValidateSkill(Context, Call)
        } else {
            self.Inner.ValidateFor(Context, Call)
        }
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if Call.Name == TaskMemoService::Tool {
            self.MemoSpec(Call)?;
            Ok(None)
        } else if ArmillaryServerPorts::Dialogue::Personal(&Call.Name) {
            Dialogue::Validate(Call)?;
            Ok(None)
        } else if Call.Name == "Skill" {
            self.ValidateSkill(Context, Call)?;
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
        if (Call.Name == TaskMemoService::Tool
            || ArmillaryServerPorts::Dialogue::Personal(&Call.Name))
            && Preview.is_none()
        {
            return self.Invoke(Context, Call, Events).await;
        }
        if Call.Name != "Skill" {
            return self
                .Inner
                .InvokePrepared(Context, Call, Preview, Events)
                .await;
        }
        if Preview.is_some() {
            return Err(Fault::New(
                "Tool.InvalidPreview",
                "Skill uses its explicit arguments for approval",
            ));
        }
        self.Invoke(Context, Call, Events).await
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if Call.Name == TaskMemoService::Tool {
            self.MemoSpec(Call)?;
            return TaskMemoService::Invoke(&self.Inner.Store, Context, Call).await;
        }
        if ArmillaryServerPorts::Dialogue::Personal(&Call.Name) {
            return Dialogue::Invoke(&self.Inner.Store, Context, Call).await;
        }
        if Call.Name != "Skill" {
            return self.Inner.Invoke(Context, Call, Events).await;
        }
        self.ValidateSkill(Context, Call)?;
        let Input: SkillInvocation = serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Fault::New("Skill.Arguments", Error.to_string()))?;
        let Alias = Input
            .Skill
            .trim()
            .strip_prefix('/')
            // A Skill may be named with or without its leading slash.
            .unwrap_or(Input.Skill.trim());
        let Skill = Context
            .Snapshot
            .SkillDefinitions
            .as_ref()
            .and_then(|Skills| Skills.get(Alias))
            .filter(|Skills| Skills::ModelInvocable(Skills))
            .ok_or_else(|| {
                Fault::New(
                    "Skill.NotFound",
                    "Skill is not model-invocable in this Session",
                )
            })?;
        let Expansion = Skills::Expand(
            Alias,
            Skill,
            Skills::CommandArguments(Input.Args.as_deref()),
            &Context.SessionId,
        )?;
        Ok(ToolResult {
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            Content: json!({"Success":true,"CommandName":Alias,"Reference":Expansion.Reference}),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
            Skill: Some(Expansion),
        })
    }
}
