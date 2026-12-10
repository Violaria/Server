//! Runs the hooks of local plugins and records what they decide.
use crate::*;
use ArmillaryCore::Hooks::{HookHost, HookVerdict};
use ArmillaryTools::HookPrograms;

/// The time all hooks of one Session event share.
const SESSION_HOOKS: Duration = Duration::from_secs(4);

pub(crate) struct Hooks {
    /// The configured hooks in the order they are asked.
    pub(crate) views: Vec<HookView>,
    pub(crate) programs: HookPrograms,
    pub(crate) tools: Arc<Tools>,
    pub(crate) store: Store,
}

/// What a hook's program answered: its objection, or why it has none to give.
type Answer = std::result::Result<Option<HookOutput>, Fault>;

/// Whether a hook limited to `tools` applies to the tool `name`.
fn covers(tools: Option<&Vec<String>>, name: &str) -> bool {
    tools.is_none_or(|tools| {
        tools.iter().any(|tool| match tool.strip_suffix('*') {
            Some(prefix) => name.starts_with(prefix),
            None => tool == name,
        })
    })
}

fn mayDecide(event: &HookEvent, decision: &str) -> bool {
    match event {
        HookEvent::PreToolUse => matches!(decision, "ask" | "deny"),
        HookEvent::PostToolUse => decision == "feedback",
        HookEvent::Stop => decision == "continue",
        _ => false,
    }
}

fn read(event: &HookEvent, printed: Value) -> Result<HookOutput> {
    let invalid = |message: &str| Fault::new("hook.invalidOutput", message);
    ValidateDocument("HookOutput", &printed).map_err(|error| invalid(&error))?;
    let output: HookOutput =
        serde_json::from_value(printed).map_err(|error| invalid(&error.to_string()))?;
    if !mayDecide(event, &output.decision) {
        return Err(invalid("The event does not allow this decision"));
    }
    Ok(output)
}

impl Hooks {
    /// The hooks of `event` for one Workspace and, for a tool event, one tool.
    fn applicable<'a>(
        &'a self,
        event: &'a HookEvent,
        workspace: &'a str,
        tool: Option<&'a str>,
    ) -> impl Iterator<Item = &'a HookView> {
        self.views.iter().filter(move |view| {
            view.event == *event
                && view.workspaces.iter().any(|granted| granted == workspace)
                && tool.is_none_or(|tool| covers(view.tools.as_ref(), tool))
        })
    }
    /// Asks one hook and records its answer. The outer error is a cancelled
    /// execution or a Store that cannot record.
    async fn ask(
        &self,
        view: &HookView,
        context: &SessionContext,
        input: &HookInput,
    ) -> Result<Answer> {
        let mut input = input.clone();
        input.hook = view.hook.clone();
        let answer = self.answer(context, &input).await;
        let (outcome, message) = match &answer {
            Err(fault) if fault.code == "run.cancelled" => return Err(Fault::cancelled()),
            Err(fault) => (fault.code.as_str(), None),
            Ok(Some(output)) => (output.decision.as_str(), Some(output.message.clone())),
            // A hook without objection leaves no event, except for Session events.
            Ok(None) if input.scope.is_some() => return Ok(answer),
            Ok(None) => ("completed", None),
        };
        self.record(view, &input, outcome, message).await?;
        Ok(answer)
    }
    async fn answer(&self, context: &SessionContext, input: &HookInput) -> Answer {
        let workspace = self.tools.workspace(context)?;
        let printed = self
            .programs
            .run(input.clone(), &workspace, &context.control.cancel)
            .await?;
        printed
            .map(|printed| read(&input.event, printed))
            .transpose()
    }
    async fn record(
        &self,
        view: &HookView,
        input: &HookInput,
        outcome: &str,
        message: Option<String>,
    ) -> Result<()> {
        let record = HookRecord {
            hook: view.hook.clone(),
            version: view.version.clone(),
            event: input.event.clone(),
            outcome: outcome.into(),
            message,
            callId: input.call.as_ref().map(|call| call.id.clone()),
            executionId: input.executionId.clone(),
        };
        let run = match input.scope {
            Some(HookScope::Run) => input.executionId.as_deref(),
            _ => None,
        };
        self.store.recordHook(&input.sessionId, run, &record).await
    }
}

/// The hooks of one main Run, sub-agent execution or workflow.
pub(crate) struct ScopedHooks {
    hooks: Arc<Hooks>,
    scope: HookScope,
    /// The workflow; a Run or Agent execution is the context's own.
    workflow: Option<String>,
}
impl ScopedHooks {
    pub(crate) fn runs(hooks: Arc<Hooks>) -> Arc<Self> {
        Self::new(hooks, HookScope::Run, None)
    }
    pub(crate) fn agents(hooks: Arc<Hooks>) -> Arc<Self> {
        Self::new(hooks, HookScope::Agent, None)
    }
    pub(crate) fn workflow(hooks: Arc<Hooks>, workflow: &str) -> Arc<Self> {
        Self::new(hooks, HookScope::Workflow, Some(workflow.into()))
    }
    fn new(hooks: Arc<Hooks>, scope: HookScope, workflow: Option<String>) -> Arc<Self> {
        Arc::new(Self {
            hooks,
            scope,
            workflow,
        })
    }
    fn input(&self, context: &SessionContext, event: HookEvent) -> HookInput {
        HookInput {
            event,
            hook: String::new(),
            sessionId: context.sessionId.clone(),
            workspaceId: context.workspaceId.clone(),
            scope: Some(self.scope.clone()),
            executionId: Some(match &self.workflow {
                Some(workflow) => workflow.clone(),
                None => context.runId.clone(),
            }),
            call: None,
            result: None,
            text: None,
            continuations: None,
            state: None,
            workspace: None,
        }
    }
    /// What the hooks of `input.event` tell the model. A failed hook tells it
    /// nothing; its record names the failure.
    async fn notices(
        &self,
        context: &SessionContext,
        tool: Option<&str>,
        input: &HookInput,
    ) -> Result<Vec<HookNotice>> {
        let mut notices = Vec::new();
        for view in self
            .hooks
            .applicable(&input.event, &context.workspaceId, tool)
        {
            if let Ok(Some(output)) = self.hooks.ask(view, context, input).await? {
                notices.push(HookNotice {
                    hook: view.hook.clone(),
                    message: output.message,
                });
            }
        }
        Ok(notices)
    }
}
#[async_trait::async_trait]
impl HookHost for ScopedHooks {
    async fn preToolUse(&self, context: &SessionContext, call: &ToolCall) -> Result<HookVerdict> {
        let mut input = self.input(context, HookEvent::PreToolUse);
        input.call = Some(call.clone());
        let mut asked = None;
        for view in self
            .hooks
            .applicable(&input.event, &context.workspaceId, Some(&call.name))
        {
            match self.hooks.ask(view, context, &input).await? {
                Err(fault) => {
                    return Ok(HookVerdict::Refuse(
                        Fault::new(
                            "hook.unavailable",
                            "A hook that checks this tool call failed, so the call was refused",
                        )
                        .param("hook", view.hook.clone())
                        .param("cause", fault.code),
                    ));
                }
                Ok(Some(output)) if output.decision == "deny" => {
                    return Ok(HookVerdict::Refuse(
                        Fault::new("hook.denied", output.message).param("hook", view.hook.clone()),
                    ));
                }
                Ok(Some(output)) if asked.is_none() => {
                    asked = Some(HookNotice {
                        hook: view.hook.clone(),
                        message: output.message,
                    });
                }
                Ok(_) => {}
            }
        }
        Ok(match asked {
            Some(notice) => HookVerdict::Ask(notice),
            None => HookVerdict::Proceed,
        })
    }
    async fn postToolUse(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        result: &ToolResult,
    ) -> Result<Vec<HookNotice>> {
        let mut input = self.input(context, HookEvent::PostToolUse);
        input.call = Some(call.clone());
        input.result = Some(result.clone());
        match self.notices(context, Some(&call.name), &input).await {
            // The result stands; the cancelled execution ends at its next safe point.
            Err(error) if error.code == "run.cancelled" => Ok(vec![]),
            notices => notices,
        }
    }
    async fn stop(
        &self,
        context: &SessionContext,
        text: &str,
        continuations: u64,
    ) -> Result<Vec<HookNotice>> {
        let mut input = self.input(context, HookEvent::Stop);
        input.text = Some(text.into());
        input.continuations = Some(continuations);
        self.notices(context, None, &input).await
    }
}

impl Host {
    pub fn hooks(&self) -> HookList {
        HookList {
            items: self.hooks.views.clone(),
        }
    }
    /// Tells the hooks of `event` that the Session's state changed.
    pub(crate) async fn runSessionHooks(&self, view: &SessionView, event: HookEvent) {
        if let Err(error) = self.askSessionHooks(view, event).await {
            eprintln!("Session hooks: {}", error.code);
        }
    }
    async fn askSessionHooks(&self, session: &SessionView, event: HookEvent) -> Result<()> {
        let mut hooks = self
            .hooks
            .applicable(&event, &session.workspaceId, None)
            .peekable();
        if hooks.peek().is_none() {
            return Ok(());
        }
        let context = SessionContext {
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: session.id.clone(),
            runId: String::new(),
            workspaceId: session.workspaceId.clone(),
            worktreeId: session
                .worktree
                .as_ref()
                .map(|worktree| worktree.id.clone()),
            snapshot: self.store.sessionSnapshot(&session.id).await?,
            control: Arc::new(Control::default()),
        };
        let input = HookInput {
            event: event.clone(),
            hook: String::new(),
            sessionId: session.id.clone(),
            workspaceId: session.workspaceId.clone(),
            scope: None,
            executionId: None,
            call: None,
            result: None,
            text: None,
            continuations: None,
            state: Some(session.state.clone()),
            workspace: None,
        };
        let deadline = tokio::time::Instant::now() + SESSION_HOOKS;
        for view in hooks {
            let asked =
                tokio::time::timeout_at(deadline, self.hooks.ask(view, &context, &input)).await;
            match asked {
                Ok(answer) => drop(answer?),
                Err(_) => {
                    self.hooks
                        .record(view, &input, "hook.timeout", None)
                        .await?;
                }
            }
        }
        Ok(())
    }
}
