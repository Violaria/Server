//! Session transitions own the command lock. External cleanup runs in order
//! under that lock, but hooks and anonymous erasure run after it is released.
use super::*;
use ArmillaryServerPorts::Principals::Resource;

pub(crate) trait SessionResources {
    async fn Worktree(
        &self,
        Workspace: &str,
        Session: &str,
        Request: &SessionWorktreeRequest,
    ) -> Result<String>;
    async fn Abandon(&self, Id: &str, Error: &Fault);
    async fn Hooks(&self, View: &SessionView, Event: HookEvent);
    fn WakeRecovery(&self);
    async fn DiscardContributions(&self, Session: &str);
    async fn CancelJobs(&self, Session: Option<&str>, Run: Option<&str>) -> Result<()>;
    async fn CloseConnections(&self, Session: &str);
    async fn ReleaseCache(&self, Session: &str) -> Result<()>;
    async fn EraseAnonymous(&self, View: &SessionView) -> Result<()>;
}

impl SessionService {
    pub(crate) async fn CreateSession(
        &self,
        Resources: &impl SessionResources,
        Caller: &Caller,
        Request: SessionCreate,
        Binding: Option<&ArmillaryStore::SandboxBinding>,
    ) -> Result<SessionView> {
        Api::ValidateSession(&Request)?;
        let Mode = match Request.ApprovalMode {
            Some(ArmillaryProtocol::ApprovalMode::ApproveAll) => Some("ApproveAll"),
            Some(ArmillaryProtocol::ApprovalMode::Auto) => Some("Auto"),
            _ => None,
        };
        if Mode.is_some() {
            crate::ApprovalModes::RequireAutomaticApproval(Caller)?;
        }
        let (RecipeId, _) = self.Store.RecipeNames(&Request.Recipe.Id).await?;
        // A deleted recipe has no newest revision, and new Sessions cannot pin an older one.
        let Latest = self
            .Store
            .LatestConfig("Recipes", RecipeId)
            .await
            .map_err(|Error| UnavailableRecipe(Error, RecipeId));
        let Reference = match Request.Recipe.Revision {
            Some(Revision) => {
                Latest?;
                VersionRef {
                    Id: RecipeId.to_owned(),
                    Revision,
                }
            }
            None => {
                Caller.Require(Resource::Recipes, RecipeId, || {
                    Fault::New("Recipe.NotFound", "Recipe is unavailable")
                })?;
                Latest?
            }
        };
        if RecipeId != Request.Recipe.Id
            && Request.Recipe.Revision.is_some()
            && self
                .Store
                .FamilyHead(&Reference)
                .await?
                .is_some_and(|Head| Head.Id != RecipeId)
        {
            return Err(Fault::New(
                "Recipe.NotFound",
                "Revision belongs to another branch",
            ));
        }
        let Key = Id();
        let (Snapshot, Model) = self
            .Configuration
            .FreezeBoundSession(
                Caller,
                &Key,
                crate::Configuration::SessionChoice {
                    Recipe: &Reference,
                    Workspace: &Request.WorkspaceId,
                    Model: Request.Model.as_deref(),
                    Controls: Request.Controls.as_ref(),
                },
                Binding,
            )
            .await?;
        let WorktreeId = match &Request.Worktree {
            Some(Worktree) => Some(
                Resources
                    .Worktree(&Request.WorkspaceId, &Key, Worktree)
                    .await?,
            ),
            None => None,
        };
        let Terms = ArmillaryStore::SessionTerms {
            Lifetime: SessionLifetime::Persistent,
            Model,
            Controls: Request.Controls.clone(),
            PrincipalId: Caller.PrincipalId().map(Into::into),
            WorktreeId: WorktreeId.clone(),
            Anonymous: Request.Anonymous == Some(true),
        };
        let Created = self
            .Store
            .CreateBoundSession(&Key, &Request.WorkspaceId, &Snapshot, &Terms, Binding)
            .await;
        if let (Err(Error), Some(Worktree)) = (&Created, &WorktreeId) {
            Resources.Abandon(Worktree, Error).await;
        }
        let mut Created = Created;
        if let Ok(View) = &mut Created
            && let Some(Mode) = Mode
        {
            View.ApprovalMode = Some(
                self.Store
                    .SetApprovalMode(&View.Id, Mode, Caller.Owner())
                    .await?,
            );
        }
        if let Ok(View) = &Created {
            if View.Anonymous == Some(true) {
                self.StartAnonymousLease(&View.Id);
            }
            Resources.Hooks(View, HookEvent::SessionStart).await;
        }
        Created
    }

    pub(crate) async fn DeleteSession(
        &self,
        Resources: &impl SessionResources,
        Caller: &Caller,
        Session: &str,
    ) -> Result<()> {
        let _Command = self.Lock(Session).await;
        self.Identity.Reach(Caller, Session).await?;
        if self.Store.Session(Session).await?.State == SessionState::Closed {
            crate::Supervision::Settled(
                "Releasing cached contents",
                Resources.ReleaseCache(Session).await,
            );
        }
        self.Store.DeleteSession(Session).await
    }
    pub(crate) async fn Lifecycle(
        &self,
        Resources: &impl SessionResources,
        Caller: &Caller,
        Key: &str,
        Action: &str,
    ) -> Result<SessionView> {
        self.Identity.Reach(Caller, Key).await?;
        ArmillaryStore::WithCommandActor(
            Caller.Actor(),
            self.ApplyLifecycle(Resources, Key, Action),
        )
        .await
    }
    pub(crate) async fn ApplyLifecycle(
        &self,
        Resources: &impl SessionResources,
        Key: &str,
        Action: &str,
    ) -> Result<SessionView> {
        let Command = self.Lock(Key).await;
        let Before = self.Store.Session(Key).await?.State;
        let Active = self.Active(Key).await;
        let Event = match Action {
            "pause" => {
                self.Store
                    .SetSessionState(
                        Key,
                        if Active.is_empty() {
                            SessionState::Paused
                        } else {
                            SessionState::Pausing
                        },
                    )
                    .await?;
                for Control in Active {
                    Control.Pause();
                }
                HookEvent::SessionPause
            }
            "resume" => {
                self.Store.BlockInputs(Key, None).await?;
                self.Store
                    .SetSessionState(Key, SessionState::Active)
                    .await?;
                let Replace = self
                    .Store
                    .Inputs(Key)
                    .await?
                    .Pending
                    .iter()
                    .any(|Input| Input.Request.Priority == InputPriority::Now);
                if Replace {
                    self.Store.RequestSessionRunCancel(Key).await?;
                }
                for Control in Active {
                    if Replace {
                        Control.Cancel.cancel();
                    } else {
                        Control.Resume();
                    }
                }
                // Queued inputs and executions of this Session are schedulable again.
                self.WakeInputs();
                self.AgentSignal().notify_one();
                Resources.WakeRecovery();
                HookEvent::SessionResume
            }
            "close" => {
                Resources.DiscardContributions(Key).await;
                self.Store
                    .SetSessionState(Key, SessionState::Closing)
                    .await?;
                let Ids = self.Store.StopSessionAgents(Key).await?;
                self.StopAgentIds(Key, &Ids).await?;
                Resources.CancelJobs(Some(Key), None).await?;
                for Control in Active {
                    Control.Cancel.cancel();
                }
                Resources.CloseConnections(Key).await;
                crate::Supervision::Settled(
                    "Releasing cached contents",
                    Resources.ReleaseCache(Key).await,
                );
                HookEvent::SessionClose
            }
            _ => return Err(Fault::New("Request.Invalid", "Unknown lifecycle command")),
        };
        self.Store.SettleSession(Key).await?;
        let View = self.Store.Session(Key).await?;
        drop(Command);
        if View.State != Before {
            Resources.Hooks(&View, Event).await;
        }
        // A closed anonymous Session is deleted now; one still closing is
        // deleted by the sweep once its work has ended.
        if View.Anonymous == Some(true)
            && let Err(Error) = Resources.EraseAnonymous(&View).await
        {
            eprintln!("Anonymous Session erasure: {}", Error.Code);
        }
        Ok(View)
    }
    /// The control of a driven Run, for the client that started it.
    pub(crate) async fn Driven(&self, Caller: &Caller, Run: &str) -> Result<Arc<Control>> {
        let View = self.Identity.ReachRun(Caller, Run).await?;
        if !Caller.HasScope(&Scope::SessionsWrite) || View.Actor != Some(Caller.Actor()) {
            return Err(Fault::New(
                "Permission.Denied",
                "Only the client that started this Run decides its steps",
            ));
        }
        self.Control(Run)
            .await
            .filter(|Control| Control.Steps.Driven())
            .ok_or_else(|| {
                Fault::New(
                    "Run.StepsEnded",
                    "The Run has ended or takes its steps from a model",
                )
            })
    }
    pub(crate) async fn Cancel(
        &self,
        Resources: &impl SessionResources,
        Caller: &Caller,
        Key: &str,
    ) -> Result<RunView> {
        self.Identity.ReachRun(Caller, Key).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store.RequestRunCancel(Key).await?;
            let Run = self.Store.Run(Key).await?;
            let Ids = self
                .Store
                .StopOriginAgents(&Run.SessionId, "Run", Key)
                .await?;
            self.StopAgentIds(&Run.SessionId, &Ids).await?;
            self.CancelRun(Key).await;
            Resources.CancelJobs(None, Some(Key)).await?;
            self.Store.Run(Key).await
        })
        .await
    }
}

/// A recipe without a newest revision, absent or deleted, is unavailable to new Sessions.
pub(crate) fn UnavailableRecipe(Error: Fault, Recipe: &str) -> Fault {
    if Error.Code == "Config.Missing" {
        Fault::New("Recipe.NotFound", "Recipe is unavailable").Param("Recipe", Recipe)
    } else {
        Error
    }
}
