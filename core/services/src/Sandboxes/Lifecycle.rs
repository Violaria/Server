//! A manager binding comes only from startup. Reaping uses the same durable
//! approval, dispatch and recovery path as an interactive operation.
use super::*;
use SandboxAction as A;
use SandboxOperationState as O;
use SandboxState as S;
use base64::{Engine, engine::general_purpose::STANDARD};

impl ServerCore {
    pub fn SandboxControlFor(self: &Arc<Self>, Id: &str) -> Result<SandboxController> {
        let Binding = self
            .SandboxBindings
            .iter()
            .find(|B| B.Assignment.SandboxId == Id)
            .ok_or_else(Unconfirmed)?;
        SandboxController::New(
            self.clone(),
            Binding.Assignment.clone(),
            Binding.Control.clone(),
        )
    }

    pub async fn ListSandboxControls(self: &Arc<Self>, Caller: &Caller) -> Result<SandboxControls> {
        Caller.RequireScope(&Scope::SandboxesManage)?;
        self.RecheckUser(Caller).await?;
        let mut Items = Vec::new();
        for Binding in &self.SandboxBindings {
            let Controller = self.SandboxControlFor(&Binding.Assignment.SandboxId)?;
            if Controller.Manager(Caller).await.is_ok() {
                Items.push(Controller.Status(Caller).await?);
            }
        }
        Ok(SandboxControls { Items })
    }
}

impl SandboxController {
    pub fn Mode(&self) -> SandboxMode {
        self.Rules.Mode.clone()
    }
    pub fn Target(&self) -> &SandboxAssignment {
        &self.Entry
    }

    async fn State(&self) -> Result<(S, Option<SandboxOperation>)> {
        self.Host
            .Store
            .SandboxControlState(&self.Entry, &self.Rules.Mode)
            .await
    }

    pub async fn Status(&self, Caller: &Caller) -> Result<SandboxControl> {
        let Confirmation = self.Manager(Caller).await?;
        let (State, Pending) = self.State().await?;
        let Guest = &self.Entry.Identity;
        let Inspect = tokio::time::timeout_at(
            Confirmation.Deadline.min(
                Instant::now() + Duration::from_millis(LimitSandboxManagerRequestMilliseconds),
            ),
            self.Control.Inspect(&Guest.ManagerId, &Guest.InstanceId),
        )
        .await;
        let Available = match Inspect {
            Ok(Ok(Value))
                if Value.Identity == *Guest && Value.SandboxId == self.Entry.SandboxId =>
            {
                Some(Value.ReadyForProbe)
            }
            _ => None,
        };
        let Plan = self.Rules.Retirement.as_ref();
        let mut Actions = Vec::new();
        if Pending.is_none() && Available.is_some() {
            match State {
                S::Reserved => Actions.push(A::Create),
                S::Stopped => {
                    if self.Rules.Mode != SandboxMode::Exclusive
                        || !self.Host.Store.SandboxRetained(&self.Entry).await?
                    {
                        Actions.push(A::Start);
                    }
                    if let Some(Plan) = Plan {
                        Actions.push(if Plan.Replacement.is_some() {
                            A::Reset
                        } else {
                            A::Destroy
                        });
                    }
                }
                S::Starting | S::Ready => Actions.push(A::Stop),
                _ => (),
            }
        }
        if self.Manager(Caller).await? != Confirmation {
            return Err(Unconfirmed());
        }
        Ok(SandboxControl {
            Id: self.Entry.SandboxId.clone(),
            Generation: Guest.Generation,
            Mode: self.Rules.Mode.clone(),
            Online: self.Host.Store.Online(&Guest.DeviceId),
            ProbeAllowed: Available == Some(true)
                && Pending.is_none()
                && matches!(State, S::Starting | S::Ready),
            State,
            Pending,
            Actions,
            Discard: Plan.is_some_and(|P| P.Discard),
            Saved: Plan.and_then(|P| P.Saved.clone()),
        })
    }

    pub(super) async fn CheckLifecycle(&self, Caller: &Caller, Action: &A) -> Result<()> {
        let Guest = &self.Entry.Identity;
        let Store = &self.Host.Store;
        if matches!(Action, A::Stop | A::Reset | A::Destroy)
            && !self.Host.Workspace.Folders.SandboxIdle(&Guest.DeviceId)
        {
            return Err(Fault::New("Sandbox.Busy", "Outstanding device calls"));
        }
        if *Action == A::Stop
            && let Some(Lease) = Store.SandboxLeaseForInstance(&self.Entry.SandboxId).await?
            && !Store.SandboxLeaseDue(&Lease.Id).await?
        {
            return Err(Unconfirmed());
        }
        if !matches!(Action, A::Reset | A::Destroy) {
            return Ok(());
        }
        Caller.RequireScope(&Scope::ApprovalsWrite)?;
        let Plan = self.Rules.Retirement.as_ref().ok_or_else(Unconfirmed)?;
        if Store.Online(&Guest.DeviceId) || self.Host.Workspace.Folders.Reached(&Guest.DeviceId) {
            return Err(Unconfirmed());
        }
        if let Some(Saved) = &Plan.Saved {
            if !Store
                .SandboxExportOwner(&self.Entry, &Saved.SessionId, Caller.Owner())
                .await?
            {
                return Err(Unconfirmed());
            }
            let (Reference, Bytes) = Store.Artifact(&Saved.SessionId, &Saved.ArtifactId).await?;
            if Reference.Sha256 != Saved.Sha256
                || ArmillaryServerPorts::Digest(&Bytes) != Saved.Sha256
                || Reference.Metadata != self.Metadata()
            {
                return Err(Unconfirmed());
            }
        }
        Ok(())
    }
    fn Metadata(&self) -> Value {
        json!({"Kind":"SandboxExport","SandboxId":self.Entry.SandboxId,"Generation":self.Entry.Identity.Generation})
    }

    pub async fn Export(
        &self,
        Caller: &Caller,
        Request: SandboxExportRequest,
    ) -> Result<ArtifactRef> {
        Caller.RequireScope(&Scope::ApprovalsWrite)?;
        Caller.RequireScope(&Scope::SessionsWrite)?;
        ValidateDocument("SandboxExportRequest", &json!(Request)).map_err(|_| Unconfirmed())?;
        let Pin = self.Manager(Caller).await?;
        let Target = &self.Entry.Identity;
        let Session = &Request.SessionId;
        if Request.Generation != Target.Generation
            || !self
                .Host
                .Store
                .SandboxExportOwner(&self.Entry, Session, Caller.Owner())
                .await?
        {
            return Err(Unconfirmed());
        }
        self.Host
            .CheckSandboxUse(Caller, &self.Entry.SandboxId)
            .await?;
        let Binding = self
            .Host
            .Identity
            .SessionBinding(Caller, Session)
            .await?
            .ok_or_else(Unconfirmed)?;
        if Binding.Identity != *Target || Binding.Selection.Id != self.Entry.SandboxId {
            return Err(Unconfirmed());
        }
        let Folder = self
            .Host
            .Store
            .Folder(&Target.FolderId)
            .await?
            .ok_or_else(Unconfirmed)?;
        let Id = Id();
        let File = Request.File;
        let Call = DeviceCall {
            Project: None,
            Id: Id.clone(),
            Kind: DeviceCallKind::SandboxExport,
            Path: Some(Folder.Path),
            Call: Some(ToolCall {
                Id: Id.clone(),
                Name: "SandboxExport".into(),
                Arguments: json!(File),
            }),
            Preview: None,
        };
        let Bytes = {
            let (Check, Reply) = self
                .Host
                .Workspace
                .Folders
                .SandboxCall(Target, Call)
                .await?;
            ValidateDocument("DeviceReply", &json!(Reply)).map_err(|_| Unconfirmed())?;
            let DeviceReply {
                Result: Some(Answer),
                Context: None,
                Preview: None,
                Fault: None,
                Running: None,
                Transfer: None,
                Shell: None,
                Shells: None,
            } = Reply
            else {
                return Err(Unconfirmed());
            };
            if Answer.CallId != Id
                || Answer.Name != "SandboxExport"
                || Answer.IsError
                || !Answer.Artifacts.is_empty()
                || Answer.Receipt.is_some()
                || Answer.Skill.is_some()
                || !Check.Current()
            {
                return Err(Unconfirmed());
            }
            let Content = Answer.Content.as_str().ok_or_else(Unconfirmed)?;
            let Bytes = STANDARD.decode(Content).map_err(|_| Unconfirmed())?;
            if Bytes.len() as u64 != File.Size
                || ArmillaryServerPorts::Digest(&Bytes) != File.Sha256
            {
                return Err(Unconfirmed());
            }
            Bytes
        };
        self.Host
            .CheckSandboxUse(Caller, &self.Entry.SandboxId)
            .await?;
        if self.Manager(Caller).await? != Pin
            || !self
                .Host
                .Identity
                .SessionBinding(Caller, Session)
                .await?
                .is_some_and(|Live| {
                    Live.Identity == Binding.Identity && Live.SameSelection(&Binding.Selection)
                })
        {
            return Err(Unconfirmed());
        }
        self.Host
            .Store
            .PublishAttachment(Session, &Bytes, "application/octet-stream", self.Metadata())
            .await
    }

    pub async fn Reap(&self) -> Result<()> {
        if self.Rules.Mode != SandboxMode::Exclusive {
            return Ok(());
        }
        // The maintenance identity needs its own explicit Manage grant, even
        // when the interactive operator has already approved a retention rule.
        let mut Worker = self.clone();
        Worker.Reaper = true;
        Worker.ReapDue().await
    }
    async fn ReapDue(&self) -> Result<()> {
        let Store = &self.Host.Store;
        let Active = Store.SandboxLeaseForInstance(&self.Entry.SandboxId).await?;
        if let Some(Lease) = &Active {
            if Lease.Generation != self.Entry.Identity.Generation
                || !Store.SandboxLeaseDue(&Lease.Id).await?
            {
                return Ok(());
            }
        } else if !self.Rules.Reclaim || !Store.SandboxRetained(&self.Entry).await? {
            return Ok(());
        }
        let Owner = Caller::LocalOwner;
        self.Manager(&Owner).await?;
        self.Reconcile().await?;
        let (State, Pending) = self.State().await?;
        if let Some(Op) = Pending {
            // Only this worker creates expiry-* ids. Never approve a user's
            // request or repeat an effect whose dispatch might have begun.
            if !Op.Id.starts_with("expiry-") || !matches!(Op.State, O::Pending | O::Approved) {
                return Err(Unconfirmed());
            }
            self.Cancel(&Owner, &Op.Id).await?;
        }
        if let Some(Lease) = Active {
            if matches!(State, S::Ready | S::Starting) {
                self.Automatic(&Owner, A::Stop).await?;
            }
            Store.ReleaseStoppedSandboxLease(&Lease.Id).await?;
        }
        if self.Rules.Reclaim && Store.SandboxRetained(&self.Entry).await? {
            self.Automatic(&Owner, A::Destroy).await?;
        }
        Ok(())
    }
    async fn Automatic(&self, Owner: &Caller, Action: A) -> Result<()> {
        let Op = self
            .RequestWithId(Owner, Action, format!("expiry-{}", Id()))
            .await?;
        let Intent = self.ApproveCurrent(Owner, Op).await?;
        if self.Dispatch(Owner, &Intent).await?.Outcome != "Succeeded" {
            return Err(Unconfirmed());
        }
        Ok(())
    }
    pub async fn Pending(&self, Caller: &Caller, Op: &SandboxOperation) -> Result<()> {
        self.Manager(Caller).await?;
        if Op.PrincipalId != Caller.Owner()
            || !matches!(Op.State, O::Pending | O::Approved)
            || self.State().await?.1.as_ref() != Some(Op)
        {
            return Err(Unconfirmed());
        }
        Ok(())
    }
}

pub(crate) fn Watch(Host: &Arc<Host>) {
    for Binding in &Host.SandboxBindings {
        let Id = Binding.Assignment.SandboxId.clone();
        let Weak = Arc::downgrade(Host);
        let Shutdown = Host.Shutdown.clone();
        Host.Tasks.spawn(async move {
            loop {
                if let Some(Server) = Weak.upgrade() {
                    if let Ok(Controller) = Server.SandboxControlFor(&Id) {
                        // A failed drain holds the lease. Only the next tick may retry.
                        let _ = Controller.Reap().await;
                    }
                } else {
                    return;
                }
                tokio::select! {
                    _=Shutdown.cancelled()=>return,
                    _=tokio::time::sleep(Duration::from_secs(LimitSandboxSweepSeconds))=>()
                }
            }
        });
    }
}
