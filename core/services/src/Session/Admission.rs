//! Both direct and queued Runs hold the Session command lock through
//! idempotency lookup, acceptance and installation of the execution control.
use super::*;
use ArmillaryServerPorts::Principals::Resource;

pub(crate) trait RunResources: SessionResources {
    fn HostId(&self) -> &str;
    async fn Reserve(&self, Session: &str, Key: &str) -> Result<MemoryFederation::Reservation<'_>>;
    fn PrepareWorkflow(
        &self,
        Session: &str,
        View: &SessionView,
        Snapshot: &SessionSnapshot,
        Request: &RunRequest,
    ) -> Result<Option<SessionSnapshot>>;
    async fn Launch(
        self: &Arc<Self>,
        Session: &str,
        Run: &RunView,
        Request: RunRequest,
        Snapshot: SessionSnapshot,
        View: &SessionView,
    );
}

pub(crate) struct Selection<'a> {
    pub Caller: &'a Caller,
    pub Actor: ExecutionActor,
    pub Session: &'a str,
    pub Key: &'a str,
    pub Request: RunRequest,
    pub Inputs: Option<Vec<SessionInput>>,
}

impl SessionService {
    pub(crate) async fn RequireStart(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: &RunRequest,
    ) -> Result<()> {
        self.Identity.Reach(Caller, Session).await?;
        if !Caller.HasScope(&Scope::SessionsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Starting a Run requires sessions:write",
            ));
        }
        if Request
            .Workflow
            .as_ref()
            .is_some_and(|W| W.Candidate.is_some())
            && ![
                Scope::ConfigurationWrite,
                Scope::SessionsRead,
                Scope::SessionsWrite,
            ]
            .iter()
            .all(|Scope| Caller.HasScope(Scope))
        {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Trial execution requires configuration write and Session read/write scopes",
            ));
        }
        if Key.starts_with("queue:") {
            return Err(Fault::New(
                "Idempotency.Reserved",
                "This key prefix belongs to the input queue",
            ));
        }
        Ok(())
    }
    pub(crate) async fn StartSelected(
        &self,
        Resources: &Arc<impl RunResources>,
        Selection: Selection<'_>,
    ) -> Result<RunView> {
        let Selection {
            Caller,
            Actor,
            Session,
            Key,
            Request,
            Inputs,
        } = Selection;
        let _Command = self.Lock(Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Server is shutting down"));
        }
        Api::ValidateRun(&Request)?;
        let View = self.Store.Session(Session).await?;
        if let Some(Run) = self.Store.LookupRun(Session, Key, &Request).await? {
            return Ok(Run);
        }
        if View.Lifetime == SessionLifetime::Run {
            return Err(Fault::New(
                "Session.SingleRun",
                "A Session created for one Run accepts no further Runs",
            ));
        }
        self.Identity.SessionBinding(Caller, Session).await?;
        let mut Refreshed = if let Some(Head) = self.Store.FamilyHead(&View.Recipe).await? {
            Some(
                self.Configuration
                    .FreezeSession(
                        Caller,
                        Session,
                        &Head,
                        &View.WorkspaceId,
                        View.Model.as_ref().map(|M| M.Id.as_str()),
                        View.Controls.as_ref(),
                    )
                    .await?,
            )
        } else {
            None
        };
        let Pinned = self.Store.SessionSnapshot(Session).await?;
        let Snapshot = match &mut Refreshed {
            Some((Snapshot, _)) => {
                if Snapshot.WorkspaceFingerprint != Pinned.WorkspaceFingerprint {
                    return Err(Fault::New(
                        "Snapshot.Mismatch",
                        "Workspace identity changed",
                    ));
                }
                Snapshot.Lineage.clone_from(&Pinned.Lineage);
                &*Snapshot
            }
            None => {
                // A dependency that states why it refuses the pinned snapshot
                // says more than the comparison below.
                self.Configuration.ValidateSnapshot(&Pinned)?;
                self.Configuration
                    .CheckFrozenSession(Session, &View, &Pinned)
                    .await?;
                &Pinned
            }
        };
        self.Configuration.ValidateSnapshot(Snapshot)?;
        if let Some(Controls) = &Request.Controls {
            self.Configuration
                .ValidateClientControls(Snapshot, Controls)?;
        }
        ArmillaryServerPorts::MemoryCapture::ValidatePolicy(
            Snapshot,
            Some(&View.WorkspaceId),
            Some(Resources.HostId()),
        )?;
        if Request.Compaction.is_some() && Snapshot.Recipe.Compaction.is_none() {
            return Err(Fault::New(
                "Compaction.Disabled",
                "Session has no compaction policy",
            ));
        }
        let Contributions = Resources.Reserve(Session, Key).await?;
        let Trial = Resources.PrepareWorkflow(Session, &View, Snapshot, &Request)?;
        let (Run, Accepted) = self
            .Store
            .AcceptRunSelected(
                Session,
                Key,
                &Request,
                ArmillaryStore::RunAdmission {
                    Actor: Some(&Actor),
                    Caller: Some(Caller),
                    Inputs: Inputs.as_deref(),
                    Trial,
                    Refreshed: Refreshed.as_ref().map(|(S, M)| (S, M.as_ref())),
                },
            )
            .await?;
        if !Accepted {
            return Ok(Run);
        }
        let Layers = self
            .Configuration
            .CompactionLayers(
                Session,
                crate::CompactionPreferences::ClientPin(Request.CompactionWindow.as_ref()),
            )
            .await?;
        self.Store.SetRunCompactionWindow(&Run.Id, &Layers).await?;
        let Snapshot = self.Store.RunSnapshot(&Run.Id).await?;
        Contributions.Attach(&Run.Id, &Snapshot);
        Resources
            .Launch(Session, &Run, Request, Snapshot, &View)
            .await;
        Ok(Run)
    }
    /// Creates a Session of an Agent Recipe that closes when its one Run ends,
    /// and accepts the Run in the same transaction. The Session key derives
    /// from the caller's scope and idempotency key, so a repeated request
    /// returns the original Run.
    pub(crate) async fn RunRecipe(
        &self,
        Resources: &Arc<impl RunResources>,
        Caller: &Caller,
        Recipe: &str,
        Key: &str,
        Request: RecipeRunRequest,
    ) -> Result<RecipeRunView> {
        Api::ValidateRecipeRun(&Request)?;
        if Request
            .Run
            .Workflow
            .as_ref()
            .is_some_and(|W| W.ConfirmationDigest.is_some())
        {
            return Err(Fault::New(
                "Workflow.ConfirmationChanged",
                "Workflow confirmation requires a preview on an existing Session",
            ));
        }
        if Request
            .Run
            .Workflow
            .as_ref()
            .is_some_and(|W| W.Candidate.is_some())
        {
            return Err(Fault::New(
                "Workflow.TrialContext",
                "Select an existing Session to run a candidate",
            ));
        }
        let Session = format!(
            "once-{}",
            &ArmillaryServerPorts::StableJson::Digest(&json!([Caller.Owner(), Key]))[..32]
        );
        let _Command = self.Lock(&Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Server is shutting down"));
        }
        let (Recipe, _) = self.Store.RecipeNames(Recipe).await?;
        Caller.Require(Resource::Recipes, Recipe, || {
            Fault::New("Recipe.NotFound", "Recipe is unavailable")
        })?;
        if let Some(Run) = self.Store.LookupRun(&Session, Key, &Request.Run).await? {
            let View = self.Identity.Reach(Caller, &Session).await?;
            if View.Recipe.Id != Recipe
                || View.WorkspaceId != Request.WorkspaceId
                || View.Controls != Request.Controls
                || View.Model.as_ref().map(|Model| &Model.Id) != Request.Model.as_ref()
                || View.Worktree.is_some() != Request.Worktree.is_some()
                || Request
                    .Worktree
                    .as_ref()
                    .and_then(|W| W.Name.as_ref())
                    .is_some_and(|Name| View.Worktree.as_ref().is_none_or(|W| &W.Name != Name))
            {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "Key was used for different session settings",
                ));
            }
            return Ok(RecipeRunView {
                SessionId: Session,
                Run,
            });
        }
        let Reference = self
            .Store
            .LatestConfig("Recipes", Recipe)
            .await
            .map_err(|Error| UnavailableRecipe(Error, Recipe))?;
        let (Snapshot, Model) = self
            .Configuration
            .FreezeSession(
                Caller,
                &Session,
                &Reference,
                &Request.WorkspaceId,
                Request.Model.as_deref(),
                Request.Controls.as_ref(),
            )
            .await?;
        if let Some(Controls) = &Request.Run.Controls {
            self.Configuration
                .ValidateClientControls(&Snapshot, Controls)?;
        }
        // A repeated request finds its Session and takes no second worktree.
        let WorktreeId = match &Request.Worktree {
            Some(Worktree) if !self.Store.SessionExists(&Session).await? => Some(
                Resources
                    .Worktree(&Request.WorkspaceId, &Session, Worktree)
                    .await?,
            ),
            _ => None,
        };
        let Terms = ArmillaryStore::SessionTerms {
            Lifetime: SessionLifetime::Run,
            Model,
            Controls: Request.Controls.clone(),
            PrincipalId: Caller.PrincipalId().map(Into::into),
            WorktreeId: WorktreeId.clone(),
            Anonymous: false,
        };
        let Accepted = self
            .Store
            .AcceptRunSession(
                ArmillaryStore::NewSession {
                    Id: &Session,
                    Workspace: &Request.WorkspaceId,
                    Snapshot: &Snapshot,
                    Terms: &Terms,
                },
                Caller,
                Key,
                &Request.Run,
            )
            .await;
        if let (Err(Error), Some(Worktree)) = (&Accepted, &WorktreeId) {
            Resources.Abandon(Worktree, Error).await;
        }
        let (Run, Accepted) = Accepted?;
        if Accepted {
            let View = self.Store.Session(&Session).await?;
            let Layers = self
                .Configuration
                .CompactionLayers(
                    &Session,
                    crate::CompactionPreferences::ClientPin(Request.Run.CompactionWindow.as_ref()),
                )
                .await?;
            self.Store.SetRunCompactionWindow(&Run.Id, &Layers).await?;
            let Frozen = self.Store.RunSnapshot(&Run.Id).await?;
            Resources
                .Launch(&Session, &Run, Request.Run, Frozen, &View)
                .await;
        }
        Ok(RecipeRunView {
            SessionId: Session,
            Run,
        })
    }
}
