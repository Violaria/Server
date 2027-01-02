//! Connect Session commands to workspace, memory, job and execution services.
use crate::*;
use ArmillaryServerPorts::RunJournal as _;

impl Session::SessionResources for ServerCore {
    async fn Worktree(
        &self,
        Workspace: &str,
        Session: &str,
        Request: &SessionWorktreeRequest,
    ) -> Result<String> {
        self.Workspace
            .SessionWorktree(Workspace, Session, Request)
            .await
    }
    async fn Abandon(&self, Id: &str, Error: &Fault) {
        self.Workspace.AbandonWorktree(Id, Error).await;
    }
    async fn Hooks(&self, View: &SessionView, Event: HookEvent) {
        self.Tooling.RunSessionHooks(View, Event).await;
    }
    fn WakeRecovery(&self) {
        self.RecoveryWake.notify_one();
    }
    async fn DiscardContributions(&self, Session: &str) {
        self.Memory.DiscardContributions(Session).await;
    }
    async fn CancelJobs(&self, Session: Option<&str>, Run: Option<&str>) -> Result<()> {
        if let Some(Jobs) = self.Jobs.Manager() {
            Jobs.CancelOwned(Session, Run).await?;
        }
        Ok(())
    }
    async fn CloseConnections(&self, Session: &str) {
        self.Tooling.Mcp.CloseSession(Session).await;
    }
    async fn ReleaseCache(&self, Session: &str) -> Result<()> {
        self.Gateway.ReleaseCachedContents(Session).await
    }
    async fn EraseAnonymous(&self, View: &SessionView) -> Result<()> {
        Host::EraseAnonymous(self, View).await
    }
}

impl Session::RunResources for ServerCore {
    fn HostId(&self) -> &str {
        &self.HostId
    }
    async fn Reserve(&self, Session: &str, Key: &str) -> Result<MemoryFederation::Reservation<'_>> {
        self.Memory.ReserveContributions(Session, Key).await
    }
    fn PrepareWorkflow(
        &self,
        Session: &str,
        View: &SessionView,
        Snapshot: &SessionSnapshot,
        Request: &RunRequest,
    ) -> Result<Option<SessionSnapshot>> {
        let Trial = self
            .Jobs
            .WorkflowTrial(Snapshot, Request.Workflow.as_ref())?;
        if let Some(Selector) = &Request.Workflow
            && let Some(Digest) = &Selector.ConfirmationDigest
        {
            let Preview = self
                .Jobs
                .WorkflowPreview(Session, View, Trial.as_ref(), Selector)?;
            ArmillaryServerPorts::RunPolicy::CheckWorkflowConfirmation(
                Digest,
                &Preview.ConfirmationDigest,
            )?;
        }
        Ok(match Trial {
            std::borrow::Cow::Owned(Candidate) => Some(Candidate),
            std::borrow::Cow::Borrowed(_) => None,
        })
    }
    async fn Launch(
        self: &Arc<Self>,
        Session: &str,
        Run: &RunView,
        Request: RunRequest,
        Snapshot: SessionSnapshot,
        View: &SessionView,
    ) {
        self.SpawnRun(Session, Run, Request, Snapshot, View).await;
    }
}

impl ServerCore {
    pub async fn CreateSession(
        &self,
        Caller: &Caller,
        Request: SessionCreate,
    ) -> Result<SessionView> {
        self.Sessions
            .CreateSession(self, Caller, Request, None)
            .await
    }
    pub async fn DeleteSession(&self, Caller: &Caller, Session: &str) -> Result<()> {
        self.Sessions.DeleteSession(self, Caller, Session).await
    }
    pub async fn Lifecycle(&self, Caller: &Caller, Key: &str, Action: &str) -> Result<SessionView> {
        self.Sessions.Lifecycle(self, Caller, Key, Action).await
    }
    pub async fn Cancel(&self, Caller: &Caller, Key: &str) -> Result<RunView> {
        self.Sessions.Cancel(self, Caller, Key).await
    }
    /// Hands a driven Run its next step and waits a while for the result.
    pub async fn StepRun(
        &self,
        Caller: &Caller,
        Run: &str,
        Call: &ToolCall,
    ) -> Result<RunStepView> {
        use base64::Engine;
        let Control = self.Sessions.Driven(Caller, Run).await?;
        let Answer = Control.Steps.Offer(Call, crate::Limits::StepWait).await?;
        Ok(match Answer {
            None => RunStepView {
                Result: None,
                Jpeg: None,
            },
            Some(Answer) => RunStepView {
                Result: Some(Answer.Result),
                Jpeg: Answer
                    .Picture
                    .map(|Bytes| base64::engine::general_purpose::STANDARD.encode(Bytes)),
            },
        })
    }
    /// The client of a driven Run sends no further step.
    pub async fn FinishRun(&self, Caller: &Caller, Run: &str) -> Result<RunView> {
        self.Sessions.Driven(Caller, Run).await?.Steps.Finish();
        self.Store.Run(Run).await
    }
    /// Ends the runs that use a phone or computer and closes the voice of
    /// their Sessions.
    pub async fn EndDeviceWork(
        &self,
        Caller: &Caller,
        Device: &str,
    ) -> Result<ArmillaryProtocol::DeviceWorkEnded> {
        Caller.RequireScope(&Scope::SessionsWrite)?;
        let mut Runs = vec![];
        let Users = match self.Jobs.Manager() {
            Some(Jobs) => Jobs.DeviceUsers(Device).await,
            None => vec![],
        };
        for (Session, Run) in Users {
            // Work of a Session the caller does not reach stays as it is.
            if self.Identity.Reach(Caller, &Session).await.is_err() {
                continue;
            }
            self.Voices.End(&Session);
            self.Cancel(Caller, &Run).await?;
            Runs.push(Run);
        }
        // A call may go on watching a screen after the Run that observed it.
        for Session in self.Gateway.Capabilities.Screens.Watching(Device) {
            if self.Identity.Reach(Caller, &Session).await.is_ok() {
                self.Voices.End(&Session);
            }
        }
        Ok(ArmillaryProtocol::DeviceWorkEnded { Runs })
    }
    /// Deletes the phone and computer screen pictures a Session kept.
    pub async fn ClearScreenPictures(
        &self,
        Caller: &Caller,
        Session: &str,
    ) -> Result<ArmillaryProtocol::ScreenPicturesCleared> {
        Caller.RequireScope(&Scope::SessionsWrite)?;
        self.Identity.Reach(Caller, Session).await?;
        self.Store.ClearScreenPictures(Session).await
    }
    pub async fn StartRun(
        self: &Arc<Self>,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: RunRequest,
    ) -> Result<RunView> {
        self.StartRunFrom(Caller, Caller.Actor(), Session, Key, Request)
            .await
    }
    pub(crate) async fn StartRunFrom(
        self: &Arc<Self>,
        Caller: &Caller,
        Actor: ExecutionActor,
        Session: &str,
        Key: &str,
        Request: RunRequest,
    ) -> Result<RunView> {
        self.Sessions
            .RequireStart(Caller, Session, Key, &Request)
            .await?;
        // Admission retains frozen snapshots across awaits. Keep this future off
        // the caller's stack on default-size worker threads.
        Box::pin(self.StartSelected(Caller, Actor, Session, Key, Request, None)).await
    }
    pub(crate) async fn StartSelected(
        self: &Arc<Self>,
        Caller: &Caller,
        Actor: ExecutionActor,
        Session: &str,
        Key: &str,
        Request: RunRequest,
        Inputs: Option<Vec<SessionInput>>,
    ) -> Result<RunView> {
        self.Sessions
            .StartSelected(
                self,
                Session::Selection {
                    Caller,
                    Actor,
                    Session,
                    Key,
                    Request,
                    Inputs,
                },
            )
            .await
    }
    pub(crate) async fn SpawnRun(
        self: &Arc<Self>,
        Session: &str,
        Run: &RunView,
        Request: RunRequest,
        Snapshot: SessionSnapshot,
        View: &SessionView,
    ) {
        let SessionControls = crate::SessionConfiguration::SessionControls(
            View.Controls.as_ref(),
            Run.Settings.as_ref(),
        );
        let Controls = ArmillaryServerPorts::ModelControls::Effective(
            Snapshot.Recipe.PinnedControls.as_ref(),
            Request.Controls.as_ref(),
            Some(&SessionControls),
        );
        let mut Snapshot = Snapshot;
        if View.Anonymous == Some(true) {
            crate::AnonymousSessions::Restrict(&mut Snapshot);
        }
        // Compaction Runs summarize with their own prompt.
        if Request.Compaction.is_none() {
            crate::SessionConfiguration::ApplyInstructions(&mut Snapshot, Run.Settings.as_ref());
        }
        let Control = Arc::new(Control::default());
        if Request.Driven == Some(true) {
            Control.Steps.Open();
        }
        if matches!(View.State, SessionState::Paused | SessionState::Pausing) {
            Control.Pause();
        }
        self.Sessions
            .BeginRun(Session, &Run.Id, Control.clone())
            .await;
        let Context = SessionContext {
            WorktreeId: View.Worktree.as_ref().map(|Worktree| Worktree.Id.clone()),
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: Some(Controls),
            SessionId: Session.into(),
            RunId: Run.Id.clone(),
            WorkspaceId: View.WorkspaceId.clone(),
            Snapshot,
            Control,
        };
        let Worker = self.clone();
        let RunId = Run.Id.clone();
        let SessionId = Session.to_string();
        let Work = async move {
            let mut Context = Context;
            if Request.Compaction.is_none() {
                crate::Dialogue::Describe(&Worker.Store, &mut Context).await;
            }
            if Request.Compaction.is_none()
                && let Err(Error) = Worker
                    .Workspace
                    .DescribePlace(&Context.SessionId, &mut Context.Snapshot)
                    .await
            {
                eprintln!("Run {}: {}", Context.RunId, Error.Code);
            }
            let Journal = Worker.Store.Journal(&Context.SessionId, &Context.RunId);
            use ArmillaryServerPorts::Orchestration::RunAction;
            let Action = if let Some(Compaction) = &Request.Compaction {
                RunAction::Compact(Compaction)
            } else if let Some(Workflow) = &Request.Workflow {
                RunAction::Workflow(Workflow)
            } else {
                RunAction::Generate
            };
            Worker
                .Executors
                .Runs
                .Execute(&Worker.Runtime, Context, Journal, Action)
                .await
        };
        let Service = self.clone();
        crate::Supervision::Supervise(&self.Tasks, Work, move |Exit| async move {
            Service.SettleRun(&SessionId, &RunId, Exit).await;
            Service.ScheduleReflection(SessionId.clone(), RunId.clone());
            Service.ScheduleIdleCompaction(SessionId, RunId);
        });
    }
    /// The Run task has ended, however it ended. The engine records its own
    /// terminal state; an abnormal exit is recorded here before ownership is
    /// released, so the Session never keeps a Run nobody executes.
    async fn SettleRun(&self, SessionId: &str, RunId: &str, Exit: Result<Result<()>>) {
        if let Some(Jobs) = self.Jobs.Manager() {
            Jobs.EndPhones(SessionId, RunId).await;
        }
        match Exit {
            Ok(Ok(())) => {}
            Ok(Err(Error)) => eprintln!("Run {RunId} ended: {}", Error.Code),
            Err(Fault) => {
                eprintln!("Run {RunId} ended: {}", Fault.Code);
                if let Err(Error) = self
                    .Store
                    .Journal(SessionId, RunId)
                    .Transition(RunState::Failed, Some(&Fault))
                    .await
                {
                    eprintln!("Run {RunId} could not be settled: {}", Error.Code);
                }
            }
        }
        if !self.Shutdown.is_cancelled()
            && self
                .Store
                .Run(RunId)
                .await
                .is_ok_and(|Run| Run.State != RunState::Completed)
            && let Ok(Ids) = self.Store.StopOriginAgents(SessionId, "Run", RunId).await
        {
            crate::Supervision::Settled(
                "Stopping Agents of an ended Run",
                self.Sessions.StopAgentIds(SessionId, &Ids).await,
            );
        }
        if !self.Shutdown.is_cancelled()
            && let Some(Jobs) = self.Jobs.Manager()
            && self
                .Store
                .Run(RunId)
                .await
                .is_ok_and(|Run| Run.State != RunState::Completed)
        {
            crate::Supervision::Settled(
                "Cancelling Jobs of an ended Run",
                Jobs.CancelOwned(None, Some(RunId)).await,
            );
        }
        self.Memory.FinishContributions(RunId).await;
        crate::Supervision::Settled(
            "Settling the Session",
            self.Store.SettleSession(SessionId).await,
        );
        self.Sessions.EndRun(RunId).await;
        if !self.Shutdown.is_cancelled() {
            crate::Supervision::Settled(
                "Closing a one-shot Session",
                self.CloseEndedRunSession(SessionId, RunId).await,
            );
        }
        // The Session no longer has a Run in flight: its queue may be served,
        // and a recovery refused while the worker was alive may proceed.
        self.Sessions.WakeInputs();
        self.RecoveryWake.notify_one();
    }
    /// A Session that lives for one Run closes when that Run is completed,
    /// failed or cancelled and nothing in it awaits a decision.
    async fn CloseEndedRunSession(&self, SessionId: &str, RunId: &str) -> Result<()> {
        let View = self.Store.Session(SessionId).await?;
        let Run = self.Store.Run(RunId).await?;
        let Ended = matches!(
            Run.State,
            RunState::Completed | RunState::Failed | RunState::Cancelled
        );
        if View.Lifetime != SessionLifetime::Run
            || View.State != SessionState::Active
            || !Ended
            || self.Store.SessionAwaitsDecision(SessionId).await?
        {
            return Ok(());
        }
        ArmillaryStore::WithCommandActor(
            ExecutionActor::Host(HostActor {
                Kind: "Host".into(),
                Task: "runSessionClose".into(),
            }),
            self.Sessions.ApplyLifecycle(self, SessionId, "close"),
        )
        .await
        .map(|_| ())
    }
    /// Creates a Session of an Agent Recipe that closes when its one Run ends,
    /// and accepts the Run in the same transaction. The Session key derives
    /// from the caller's scope and idempotency key, so a repeated request
    /// returns the original Run.
    pub async fn RunRecipe(
        self: &Arc<Self>,
        Caller: &Caller,
        Recipe: &str,
        Key: &str,
        Request: RecipeRunRequest,
    ) -> Result<RecipeRunView> {
        self.Sessions
            .RunRecipe(self, Caller, Recipe, Key, Request)
            .await
    }
    pub async fn Stop(&self) {
        if let Some(Triggers) = self.Triggers.get() {
            Triggers.Stop().await;
        }
        self.Shutdown.cancel();
        self.Tooling.Mcp.Shutdown().await;
        self.Tasks.close();
        self.Sessions.Interrupt().await;
        if let Some(Jobs) = self.Jobs.Manager() {
            Jobs.Stop().await;
        }
        if tokio::time::timeout(Duration::from_secs(5), self.Tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Shutdown deadline reached; unresolved work will be classified at startup");
        }
        self.Memory.ClearContributions().await;
    }
}
