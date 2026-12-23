//! Runs the hooks of local plugins and of the configuration, and records what
//! they decide.
use super::*;
use crate::CapabilityRouting::{Capabilities, CapabilityInvocation};
use ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority;
use ArmillaryServerPorts::Hooks::{HookHost, HookVerdict};
use ArmillaryServerPorts::StableJson;
use ArmillaryTools::{HookProgram, HookPrograms, WorkerSandbox};
use std::sync::RwLock;

/// The time all hooks of one Session event share.
const SessionHooks: Duration = Duration::from_secs(4);

pub(crate) struct Hooks {
    /// The hooks of the local plugins, as the Host's configuration file has them.
    Plugins: Vec<LocalPlugins::LocalPlugin>,
    Sandbox: Option<WorkerSandbox>,
    /// What runs now; publishing or deleting a hook replaces it.
    Current: RwLock<Arc<Loaded>>,
    /// Held while the hooks are read again, so the last read is the newest.
    Reading: Mutex<()>,
    Tools: Arc<Tools>,
    Store: Store,
    Capabilities: Arc<Capabilities>,
}

/// The hooks in the order they are asked, with their programs and checks.
struct Loaded {
    Views: Vec<HookView>,
    Programs: HookPrograms,
    Checks: BTreeMap<String, Judge>,
}

/// A published check and the decision binding it asks, resolved when the
/// hooks were read; a binding that does not resolve fails every check.
struct Judge {
    Check: HookCheck,
    Binding: std::result::Result<ResolvedCapability, Fault>,
}

/// The longest a check may take: a remote decision model answers in seconds.
const CheckTimeLimit: u64 = 60;
/// The capability a check asks.
const DecisionCapability: &str = "Text.Decide";

/// Whether a hook limited to `recipes` applies to a Session of `recipe`: the
/// Recipe or its family before `@` is named.
fn ForRecipe(Recipes: Option<&Vec<String>>, Recipe: &str) -> bool {
    let Family = Recipe.split_once('@').map_or(Recipe, |(Family, _)| Family);
    Recipes.is_none_or(|Recipes| Recipes.iter().any(|Id| Id == Recipe || Id == Family))
}

/// What the decision model reads: the pending call and the results before it.
fn CheckState(Call: &ToolCall, Recent: &[HookRecentResult]) -> String {
    let mut Arguments = Call.Arguments.to_string();
    if Arguments.len() > 4096 {
        let mut End = 4096;
        while !Arguments.is_char_boundary(End) {
            End -= 1;
        }
        Arguments.truncate(End);
    }
    let mut State = format!(
        "# Pending action\nTool: {}\nArguments: {}\n\n# Recent results, newest first\n",
        Call.Name, Arguments
    );
    if Recent.is_empty() {
        State.push_str("(none)\n");
    }
    for Result in Recent {
        State.push_str(&format!(
            "\n## {}{}\n{}\n",
            Result.Name,
            if Result.IsError { " (failed)" } else { "" },
            Result.Content
        ));
    }
    State
}

/// The program of a published hook: its script as an argument of the
/// interpreter, run where every sandbox already reads.
fn Program(Definition: &HookDefinition, Script: &HookScript) -> HookProgram {
    let (Interpreter, Options): (_, &[&str]) = match Script.Language {
        HookLanguage::Python => ("/usr/bin/python3", &["-I", "-c"]),
        HookLanguage::Shell => ("/usr/bin/bash", &["-c"]),
    };
    HookProgram {
        Id: Definition.Id.clone(),
        Program: Interpreter.into(),
        Arguments: Options
            .iter()
            .map(|Option| (*Option).to_owned())
            .chain([Script.Source.clone()])
            .collect(),
        Directory: "/usr/bin".into(),
        Files: None,
        TimeoutSeconds: Definition.TimeoutSeconds,
        ReadsWorkspace: Definition.ReadsWorkspace,
    }
}

impl Loaded {
    /// The hooks of `event` for one Workspace and, for a tool event, one tool.
    fn Applicable<'a>(
        &'a self,
        Event: &'a HookEvent,
        Context: &'a SessionContext,
        Tool: Option<&'a str>,
    ) -> impl Iterator<Item = &'a HookView> {
        self.Views.iter().filter(move |View| {
            View.Event == *Event
                && View
                    .Workspaces
                    .as_ref()
                    .is_none_or(|Granted| Granted.iter().any(|Id| *Id == Context.WorkspaceId))
                && ForRecipe(View.Recipes.as_ref(), &Context.Snapshot.Recipe.Id)
                && Tool.is_none_or(|Tool| Covers(View.Tools.as_ref(), Tool))
        })
    }
}

/// What a hook's program answered: its objection, or why it has none to give.
type Answer = std::result::Result<Option<HookOutput>, Fault>;

/// Whether a hook limited to `tools` applies to the tool `name`.
fn Covers(Tools: Option<&Vec<String>>, Name: &str) -> bool {
    Tools.is_none_or(|Tools| {
        Tools.iter().any(|Tool| match Tool.strip_suffix('*') {
            Some(Prefix) => Name.starts_with(Prefix),
            None => Tool == Name,
        })
    })
}

fn MayDecide(Event: &HookEvent, Decision: &str) -> bool {
    match Event {
        HookEvent::PreToolUse => matches!(Decision, "Ask" | "Deny"),
        HookEvent::PostToolUse => Decision == "Feedback",
        HookEvent::Stop => Decision == "Continue",
        _ => false,
    }
}

fn Read(Event: &HookEvent, Printed: Value) -> Result<HookOutput> {
    let Invalid = |Message: &str| Fault::New("Hook.InvalidOutput", Message);
    ValidateDocument("HookOutput", &Printed).map_err(|Error| Invalid(&Error))?;
    let Output: HookOutput =
        serde_json::from_value(Printed).map_err(|Error| Invalid(&Error.to_string()))?;
    if !MayDecide(Event, &Output.Decision) {
        return Err(Invalid("The event does not allow this decision"));
    }
    Ok(Output)
}

impl Hooks {
    pub(crate) async fn Open(
        Config: &HostConfig,
        Tools: Arc<Tools>,
        Store: Store,
        Capabilities: Arc<Capabilities>,
    ) -> Result<Self> {
        let Plugins = Config.LocalPlugins.clone();
        let Sandbox = Config.WorkerSandbox();
        let Loaded = Self::Load(&Plugins, Sandbox.as_ref(), &Store, &Capabilities).await?;
        Ok(Self {
            Plugins,
            Sandbox,
            Current: RwLock::new(Arc::new(Loaded)),
            Reading: Mutex::default(),
            Tools,
            Store,
            Capabilities,
        })
    }
    /// The `Text.Decide` binding `id` names, at its newest revision.
    async fn DecisionBinding(
        Store: &Store,
        Capabilities: &Capabilities,
        Id: &str,
    ) -> Result<ResolvedCapability> {
        let Invalid = |Error: serde_json::Error| Fault::New("Config.Invalid", Error.to_string());
        let Reference = |Id: &str| ConfigRef { Id: Id.into() };
        let Binding: CapabilityBinding = serde_json::from_value(
            Store
                .ResolvedConfig("CapabilityBindings", &Reference(Id))
                .await?,
        )
        .map_err(Invalid)?;
        if Binding.Capability.Id != DecisionCapability {
            return Err(Fault::New(
                "Config.Invalid",
                "A check asks a Text.Decide capability binding",
            )
            .Param("Field", "Check.Binding"));
        }
        let Capability: CapabilityDefinition = serde_json::from_value(
            Store
                .ResolvedConfig("Capabilities", &Binding.Capability)
                .await?,
        )
        .map_err(Invalid)?;
        let Instance: BackendInstance =
            serde_json::from_value(Store.ResolvedConfig("Instances", &Binding.Instance).await?)
                .map_err(Invalid)?;
        let Instance = ArmillaryServerPorts::Configuration::BindingInstance(
            Instance,
            Some(&Binding.Capability.Id),
        );
        Capabilities.PinService(Binding, Capability, Instance)
    }
    /// The hooks of the plugins, then the enabled published ones by ID. A
    /// published hook that can no longer run stays listed, so that a call it
    /// checks is refused rather than let through.
    async fn Load(
        Plugins: &[LocalPlugins::LocalPlugin],
        Sandbox: Option<&WorkerSandbox>,
        Store: &Store,
        Capabilities: &Capabilities,
    ) -> Result<Loaded> {
        let mut Checks = BTreeMap::new();
        let (mut Views, Programs) = LocalPlugins::Hooks(Plugins)?;
        let mut Programs = HookPrograms::New(Programs, Sandbox.cloned())?;
        let mut Newest = BTreeMap::new();
        for Body in Store.Configs("Hooks").await? {
            let Definition: HookDefinition = serde_json::from_value(Body)
                .map_err(|Error| Fault::New("Config.Invalid", Error.to_string()))?;
            Newest.insert(Definition.Id.clone(), Definition);
        }
        for Definition in Newest.into_values().filter(|Hook| Hook.Enabled) {
            if Views.iter().any(|View| View.Hook == Definition.Id) {
                eprintln!("Hook {}: a local plugin has this name", Definition.Id);
                continue;
            }
            match (&Definition.Script, &Definition.Check) {
                (Some(Script), _) => {
                    if let Err(Error) = Programs.Add(Program(&Definition, Script), Sandbox) {
                        eprintln!("Hook {}: {}", Definition.Id, Error.Code);
                    }
                }
                (None, Some(Check)) => {
                    let Binding = Self::DecisionBinding(Store, Capabilities, &Check.Binding).await;
                    if let Err(Error) = &Binding {
                        eprintln!("Hook {}: {}", Definition.Id, Error.Code);
                    }
                    Checks.insert(
                        Definition.Id.clone(),
                        Judge {
                            Check: Check.clone(),
                            Binding,
                        },
                    );
                }
                (None, None) => eprintln!("Hook {}: no script or check", Definition.Id),
            }
            Views.push(HookView {
                Hook: Definition.Id,
                Plugin: None,
                Version: Definition.Revision.to_string(),
                Event: Definition.Event,
                Tools: Definition.Tools,
                Workspaces: Definition.Workspaces,
                Recipes: Definition.Recipes,
                Recent: Definition.Recent,
                Check: Definition.Check.is_some().then_some(true),
                ReadsWorkspace: Definition.ReadsWorkspace,
                TimeoutSeconds: Definition.TimeoutSeconds,
            });
        }
        Ok(Loaded {
            Views,
            Programs,
            Checks,
        })
    }
    /// Reads the published hooks again; calls under way keep those they began with.
    pub(crate) async fn Reload(&self) -> Result<()> {
        let _Reading = self.Reading.lock().await;
        let Loaded = Self::Load(
            &self.Plugins,
            self.Sandbox.as_ref(),
            &self.Store,
            &self.Capabilities,
        )
        .await?;
        *self.Current.write().expect("hooks") = Arc::new(Loaded);
        Ok(())
    }
    fn Current(&self) -> Arc<Loaded> {
        self.Current.read().expect("hooks").clone()
    }
    /// Refuses a definition this Host could not run.
    pub(crate) async fn Validate(&self, Definition: &HookDefinition) -> Result<()> {
        let Invalid = |Field: &str, Message: &str| {
            Err(Fault::New("Config.Invalid", Message).Param("Field", Field))
        };
        if Definition.Recent.is_some()
            && !matches!(
                Definition.Event,
                HookEvent::PreToolUse | HookEvent::PostToolUse
            )
        {
            return Invalid("Recent", "Only a tool event reads recent results");
        }
        let Limit = match &Definition.Check {
            Some(Check) => {
                if Definition.Event != HookEvent::PreToolUse {
                    return Invalid("Check", "A check runs only before a tool call");
                }
                let mut Names = std::collections::BTreeSet::new();
                if !Check.Rules.iter().all(|Rule| Names.insert(&Rule.Name)) {
                    return Invalid("Check.Rules", "Rule names repeat");
                }
                Self::DecisionBinding(&self.Store, &self.Capabilities, &Check.Binding).await?;
                CheckTimeLimit
            }
            None => LocalPlugins::TimeLimit(&Definition.Event),
        };
        if Definition.TimeoutSeconds > Limit {
            return Err(
                Fault::New("Config.Invalid", "The event does not allow this time limit")
                    .Param("Field", "TimeoutSeconds")
                    .Param("Limit", Limit),
            );
        }
        if !LocalPlugins::ValidTools(&Definition.Event, Definition.Tools.as_deref()) {
            return Invalid("Tools", "The event does not allow these tools");
        }
        let Taken = self
            .Current()
            .Views
            .iter()
            .any(|View| View.Plugin.is_some() && View.Hook == Definition.Id);
        if Taken {
            return Invalid("Id", "A local plugin has a hook of this name");
        }
        match (&Definition.Script, &Definition.Check) {
            (Some(Script), None) => {
                HookPrograms::New(vec![Program(Definition, Script)], self.Sandbox.clone()).map(drop)
            }
            (None, Some(_)) => Ok(()),
            _ => Invalid("Script", "A hook has either a script or a check"),
        }
    }
    /// Asks one hook and records its answer. The outer error is a cancelled
    /// execution or a Store that cannot record.
    async fn Ask(
        &self,
        Loaded: &Loaded,
        View: &HookView,
        Context: &SessionContext,
        Input: &HookInput,
    ) -> Result<Answer> {
        let mut Input = Input.clone();
        Input.Hook = View.Hook.clone();
        let Answer = match self.Recent(View, Context, &Input).await {
            Ok(Recent) => {
                Input.Recent = Recent;
                match Loaded.Checks.get(&View.Hook) {
                    Some(Judge) => self.Judge(Judge, View, Context, &Input).await,
                    None => self.Answer(Loaded, Context, &Input).await,
                }
            }
            Err(Error) => Err(Error),
        };
        let (Outcome, Message) = match &Answer {
            Err(Fault) if Fault.Code == "Run.Cancelled" => return Err(Fault::Cancelled()),
            Err(Fault) => (Fault.Code.as_str(), None),
            Ok(Some(Output)) => (Output.Decision.as_str(), Some(Output.Message.clone())),
            // A hook without objection leaves no event, except for Session events.
            Ok(None) if Input.Scope.is_some() => return Ok(Answer),
            Ok(None) => ("Completed", None),
        };
        self.Record(View, &Input, Outcome, Message).await?;
        Ok(Answer)
    }
    /// The results of the execution before the call, as many as the hook reads.
    async fn Recent(
        &self,
        View: &HookView,
        Context: &SessionContext,
        Input: &HookInput,
    ) -> Result<Option<Vec<HookRecentResult>>> {
        let Wanted = View.Recent.map_or(0, |Count| Count as usize);
        let (Some(Execution), Some(Call)) = (Input.ExecutionId.as_deref(), Input.Call.as_ref())
        else {
            return Ok(None);
        };
        if Wanted == 0 {
            return Ok(None);
        }
        let Recent = self
            .Store
            .RecentToolResults(&Context.SessionId, Execution, Some(&Call.Id), Wanted)
            .await?;
        Ok(Some(Recent))
    }
    /// Asks the decision model whether the pending call breaks a rule of the
    /// check. The first rule at or above the threshold decides; a refused or
    /// missing answer is a failure, which refuses the call.
    async fn Judge(
        &self,
        Judge: &Judge,
        View: &HookView,
        Context: &SessionContext,
        Input: &HookInput,
    ) -> Answer {
        let Binding = Judge.Binding.as_ref().map_err(Clone::clone)?;
        let Call = Input
            .Call
            .as_ref()
            .ok_or_else(|| Fault::New("Hook.CheckInput", "A check needs a pending tool call"))?;
        let Recent = Input.Recent.as_deref().map_or(&[][..], |Recent| Recent);
        let Request = DecisionInput {
            State: CheckState(Call, Recent),
            Images: None,
            Questions: Judge
                .Check
                .Rules
                .iter()
                .map(|Rule| DecisionQuestion {
                    Name: Rule.Name.clone(),
                    Kind: DecisionKind::Binary,
                    Question: format!(
                        "Does carrying out the pending action break this rule? {}",
                        Rule.Text
                    ),
                    Options: None,
                    Image: None,
                })
                .collect(),
        };
        let Operation = StableJson::Digest(&json!([
            "HookCheck",
            View.Hook,
            View.Version,
            Context.SessionId,
            Input.ExecutionId,
            Call.Id
        ]));
        let Authority = DispatchAuthority {
            Owner: GatewayCallOwner::Host(GatewayHostOwner {
                SessionId: Some(Context.SessionId.clone()),
                Kind: "Host".into(),
                OperationId: Operation.clone(),
            }),
            Fence: None,
        };
        // The check is Host work for the Session, so it carries no Run.
        let Owned = SessionContext {
            RunId: String::new(),
            ..Context.clone()
        };
        let Request = json!(Request);
        let Asked = self.Capabilities.CallGoverned(
            CapabilityInvocation {
                Context: Some(&Owned),
                Authority: &Authority,
                Consumer: "Host.Capability",
                Operation: &Operation,
                Fingerprint: None,
            },
            Binding,
            &Request,
            &Context.Control.Cancel,
        );
        let Output = tokio::time::timeout(Duration::from_secs(View.TimeoutSeconds), Asked)
            .await
            .map_err(|_| Fault::New("Hook.Timeout", "The check did not answer in time"))??;
        let Decided: DecisionOutput = serde_json::from_value(Output.Data)
            .map_err(|Error| Fault::New("Hook.CheckOutput", Error.to_string()))?;
        let Threshold = Judge.Check.Threshold.map_or(0.5, |Threshold| Threshold);
        for Rule in &Judge.Check.Rules {
            let Answer = Decided
                .Answers
                .iter()
                .find(|Answer| Answer.Name == Rule.Name);
            let Probability = match Answer {
                Some(Answer) if Answer.Outcome == DecisionOutcome::Answered => Answer.Probability,
                _ => None,
            }
            .ok_or_else(|| {
                Fault::New(
                    "Hook.CheckUnanswered",
                    "The decision model left a rule unanswered",
                )
                .Param("Rule", Rule.Name.clone())
            })?;
            if Probability >= Threshold {
                return Ok(Some(HookOutput {
                    Decision: match Judge.Check.Decision {
                        HookCheckDecision::Deny => "Deny",
                        HookCheckDecision::Ask => "Ask",
                    }
                    .into(),
                    Message: format!("{}: {} (p = {:.2})", Rule.Name, Rule.Text, Probability),
                }));
            }
        }
        Ok(None)
    }
    async fn Answer(&self, Loaded: &Loaded, Context: &SessionContext, Input: &HookInput) -> Answer {
        // A folder of a client's device is not on the Host.
        let Workspace = match Context.Snapshot.Folder {
            Some(_) => None,
            None => Some(self.Tools.Workspace(Context)?),
        };
        let Printed = Loaded
            .Programs
            .Run(Input.clone(), Workspace.as_ref(), &Context.Control.Cancel)
            .await?;
        Printed
            .map(|Printed| Read(&Input.Event, Printed))
            .transpose()
    }
    async fn Record(
        &self,
        View: &HookView,
        Input: &HookInput,
        Outcome: &str,
        Message: Option<String>,
    ) -> Result<()> {
        let Record = HookRecord {
            Hook: View.Hook.clone(),
            Version: View.Version.clone(),
            Event: Input.Event.clone(),
            Outcome: Outcome.into(),
            Message,
            CallId: Input.Call.as_ref().map(|Call| Call.Id.clone()),
            ExecutionId: Input.ExecutionId.clone(),
        };
        let Run = match Input.Scope {
            Some(HookScope::Run) => Input.ExecutionId.as_deref(),
            _ => None,
        };
        self.Store.RecordHook(&Input.SessionId, Run, &Record).await
    }
}

/// The hooks of one main Run, sub-agent execution or workflow.
pub(crate) struct ScopedHooks {
    Hooks: Arc<Hooks>,
    Scope: HookScope,
    /// The workflow; a Run or Agent execution is the context's own.
    Workflow: Option<String>,
}
impl ScopedHooks {
    pub(crate) fn Runs(Hooks: Arc<Hooks>) -> Arc<Self> {
        Self::New(Hooks, HookScope::Run, None)
    }
    pub(crate) fn Agents(Hooks: Arc<Hooks>) -> Arc<Self> {
        Self::New(Hooks, HookScope::Agent, None)
    }
    pub(crate) fn Workflow(Hooks: Arc<Hooks>, Workflow: &str) -> Arc<Self> {
        Self::New(Hooks, HookScope::Workflow, Some(Workflow.into()))
    }
    fn New(Hooks: Arc<Hooks>, Scope: HookScope, Workflow: Option<String>) -> Arc<Self> {
        Arc::new(Self {
            Hooks,
            Scope,
            Workflow,
        })
    }
    fn Input(&self, Context: &SessionContext, Event: HookEvent) -> HookInput {
        HookInput {
            Event,
            Hook: String::new(),
            SessionId: Context.SessionId.clone(),
            WorkspaceId: Context.WorkspaceId.clone(),
            Scope: Some(self.Scope.clone()),
            ExecutionId: Some(match &self.Workflow {
                Some(Workflow) => Workflow.clone(),
                None => Context.RunId.clone(),
            }),
            Call: None,
            Result: None,
            Text: None,
            Continuations: None,
            State: None,
            Workspace: None,
            Recent: None,
        }
    }
    /// What the hooks of `input.event` tell the model. A failed hook tells it
    /// nothing; its record names the failure.
    async fn Notices(
        &self,
        Context: &SessionContext,
        Tool: Option<&str>,
        Input: &HookInput,
    ) -> Result<Vec<HookNotice>> {
        let mut Notices = Vec::new();
        let Loaded = self.Hooks.Current();
        for View in Loaded.Applicable(&Input.Event, Context, Tool) {
            if let Ok(Some(Output)) = self.Hooks.Ask(&Loaded, View, Context, Input).await? {
                Notices.push(HookNotice {
                    Hook: View.Hook.clone(),
                    Message: Output.Message,
                });
            }
        }
        Ok(Notices)
    }
}
#[async_trait::async_trait]
impl HookHost for ScopedHooks {
    async fn PreToolUse(&self, Context: &SessionContext, Call: &ToolCall) -> Result<HookVerdict> {
        let mut Input = self.Input(Context, HookEvent::PreToolUse);
        Input.Call = Some(Call.clone());
        let mut Asked = None;
        let Loaded = self.Hooks.Current();
        for View in Loaded.Applicable(&Input.Event, Context, Some(&Call.Name)) {
            match self.Hooks.Ask(&Loaded, View, Context, &Input).await? {
                Err(Fault) => {
                    return Ok(HookVerdict::Refuse(
                        Fault::New(
                            "Hook.Unavailable",
                            "A hook that checks this tool call failed, so the call was refused",
                        )
                        .Param("Hook", View.Hook.clone())
                        .Param("Cause", Fault.Code),
                    ));
                }
                Ok(Some(Output)) if Output.Decision == "Deny" => {
                    return Ok(HookVerdict::Refuse(
                        Fault::New("Hook.Denied", Output.Message).Param("Hook", View.Hook.clone()),
                    ));
                }
                Ok(Some(Output)) if Asked.is_none() => {
                    Asked = Some(HookNotice {
                        Hook: View.Hook.clone(),
                        Message: Output.Message,
                    });
                }
                Ok(_) => {}
            }
        }
        Ok(match Asked {
            Some(Notice) => HookVerdict::Ask(Notice),
            None => HookVerdict::Proceed,
        })
    }
    async fn PostToolUse(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Result: &ToolResult,
    ) -> Result<Vec<HookNotice>> {
        let mut Input = self.Input(Context, HookEvent::PostToolUse);
        Input.Call = Some(Call.clone());
        Input.Result = Some(Result.clone());
        match self.Notices(Context, Some(&Call.Name), &Input).await {
            // The result stands; the cancelled execution ends at its next safe point.
            Err(Error) if Error.Code == "Run.Cancelled" => Ok(vec![]),
            Notices => Notices,
        }
    }
    async fn Stop(
        &self,
        Context: &SessionContext,
        Text: &str,
        Continuations: u64,
    ) -> Result<Vec<HookNotice>> {
        let mut Input = self.Input(Context, HookEvent::Stop);
        Input.Text = Some(Text.into());
        Input.Continuations = Some(Continuations);
        self.Notices(Context, None, &Input).await
    }
}

impl ToolService {
    pub fn Hooks(&self) -> HookList {
        HookList {
            Items: self.Hooks.Current().Views.clone(),
        }
    }
    /// Tells the hooks of `event` that the Session's state changed.
    pub(crate) async fn RunSessionHooks(&self, View: &SessionView, Event: HookEvent) {
        if let Err(Error) = self.AskSessionHooks(View, Event).await {
            eprintln!("Session hooks: {}", Error.Code);
        }
    }
    async fn AskSessionHooks(&self, Session: &SessionView, Event: HookEvent) -> Result<()> {
        let Loaded = self.Hooks.Current();
        if !Loaded.Views.iter().any(|View| View.Event == Event) {
            return Ok(());
        }
        let Context = SessionContext {
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: Session.Id.clone(),
            RunId: String::new(),
            WorkspaceId: Session.WorkspaceId.clone(),
            WorktreeId: Session
                .Worktree
                .as_ref()
                .map(|Worktree| Worktree.Id.clone()),
            Snapshot: self.Store.SessionSnapshot(&Session.Id).await?,
            Control: Arc::new(Control::default()),
        };
        let Input = HookInput {
            Event: Event.clone(),
            Hook: String::new(),
            SessionId: Session.Id.clone(),
            WorkspaceId: Session.WorkspaceId.clone(),
            Scope: None,
            ExecutionId: None,
            Call: None,
            Result: None,
            Text: None,
            Continuations: None,
            State: Some(Session.State.clone()),
            Workspace: None,
            Recent: None,
        };
        let Deadline = tokio::time::Instant::now() + SessionHooks;
        for View in Loaded.Applicable(&Event, &Context, None) {
            let Asked =
                tokio::time::timeout_at(Deadline, self.Hooks.Ask(&Loaded, View, &Context, &Input))
                    .await;
            match Asked {
                Ok(Answer) => drop(Answer?),
                Err(_) => {
                    self.Hooks
                        .Record(View, &Input, "Hook.Timeout", None)
                        .await?;
                }
            }
        }
        Ok(())
    }
}
