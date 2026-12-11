//! Runs the hooks of local plugins and records what they decide.
use crate::*;
use ArmillaryCore::Hooks::{HookHost, HookVerdict};
use ArmillaryTools::HookPrograms;

/// The time all hooks of one Session event share.
const SessionHooks: Duration = Duration::from_secs(4);

pub(crate) struct Hooks {
    /// The configured hooks in the order they are asked.
    pub(crate) Views: Vec<HookView>,
    pub(crate) Programs: HookPrograms,
    pub(crate) Tools: Arc<Tools>,
    pub(crate) Store: Store,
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
    /// The hooks of `event` for one Workspace and, for a tool event, one tool.
    fn Applicable<'a>(
        &'a self,
        Event: &'a HookEvent,
        Workspace: &'a str,
        Tool: Option<&'a str>,
    ) -> impl Iterator<Item = &'a HookView> {
        self.Views.iter().filter(move |View| {
            View.Event == *Event
                && View.Workspaces.iter().any(|Granted| Granted == Workspace)
                && Tool.is_none_or(|Tool| Covers(View.Tools.as_ref(), Tool))
        })
    }
    /// Asks one hook and records its answer. The outer error is a cancelled
    /// execution or a Store that cannot record.
    async fn Ask(
        &self,
        View: &HookView,
        Context: &SessionContext,
        Input: &HookInput,
    ) -> Result<Answer> {
        let mut Input = Input.clone();
        Input.Hook = View.Hook.clone();
        let Answer = self.Answer(Context, &Input).await;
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
    async fn Answer(&self, Context: &SessionContext, Input: &HookInput) -> Answer {
        let Workspace = self.Tools.Workspace(Context)?;
        let Printed = self
            .Programs
            .Run(Input.clone(), &Workspace, &Context.Control.Cancel)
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
        for View in self
            .Hooks
            .Applicable(&Input.Event, &Context.WorkspaceId, Tool)
        {
            if let Ok(Some(Output)) = self.Hooks.Ask(View, Context, Input).await? {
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
        for View in self
            .Hooks
            .Applicable(&Input.Event, &Context.WorkspaceId, Some(&Call.Name))
        {
            match self.Hooks.Ask(View, Context, &Input).await? {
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

impl Host {
    pub fn Hooks(&self) -> HookList {
        HookList {
            Items: self.Hooks.Views.clone(),
        }
    }
    /// Tells the hooks of `event` that the Session's state changed.
    pub(crate) async fn RunSessionHooks(&self, View: &SessionView, Event: HookEvent) {
        if let Err(Error) = self.AskSessionHooks(View, Event).await {
            eprintln!("Session hooks: {}", Error.Code);
        }
    }
    async fn AskSessionHooks(&self, Session: &SessionView, Event: HookEvent) -> Result<()> {
        let mut Hooks = self
            .Hooks
            .Applicable(&Event, &Session.WorkspaceId, None)
            .peekable();
        if Hooks.peek().is_none() {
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
        };
        let Deadline = tokio::time::Instant::now() + SessionHooks;
        for View in Hooks {
            let Asked =
                tokio::time::timeout_at(Deadline, self.Hooks.Ask(View, &Context, &Input)).await;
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
