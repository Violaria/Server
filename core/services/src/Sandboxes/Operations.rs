//! Trusted assembly supplies the inventory and control port. An HTTP
//! caller cannot nominate a manager, substitute an approval or replay a write.
use super::*;
use ArmillaryServerPorts::Sandboxes::Control;
use SandboxOperationState as State;

#[derive(Clone)]
pub struct SandboxController {
    pub(super) Reaper: bool,
    pub(super) Host: Arc<Host>,
    pub(super) Entry: SandboxAssignment,
    pub(super) Control: Arc<dyn Control>,
    Configured: bool,
    pub(super) Rules: ArmillaryServerPorts::Sandboxes::Management,
}

impl SandboxController {
    pub fn New(
        Host: Arc<Host>,
        Entry: SandboxAssignment,
        Control: Arc<dyn Control>,
    ) -> Result<Self> {
        ValidateDocument("SandboxAssignment", &json!(Entry)).map_err(|_| Unconfirmed())?;
        if Entry.Template.Digest != Entry.Identity.TemplateDigest
            || Entry.Template.NetworkProfile != "Isolated"
        {
            return Err(Unconfirmed());
        }
        let Policy = Host
            .SandboxEnrollment
            .as_ref()
            .and_then(|E| E.Policy.Management(&Entry.SandboxId));
        let Configured = Policy.is_some();
        let Rules = match Policy {
            Some(Rules) => Rules,
            None => ArmillaryServerPorts::Sandboxes::Management {
                Mode: SandboxMode::Resident,
                Retirement: None,
                Reclaim: false,
            },
        };
        Ok(Self {
            Reaper: false,
            Configured,
            Rules,
            Host,
            Entry,
            Control,
        })
    }

    pub(super) async fn Manager(&self, Caller: &Caller) -> Result<Confirmation> {
        Caller.RequireScope(&Scope::SandboxesManage)?;
        self.Host.RecheckUser(Caller).await?;
        let Enrollment = self
            .Host
            .SandboxEnrollment
            .as_ref()
            .ok_or_else(Unconfirmed)?;
        let Id = &self.Entry.SandboxId;
        let Confirmation = Enrollment.Policy.Confirmed(Id).ok_or_else(Unconfirmed)?;
        if Enrollment.Policy.Management(Id).as_ref() != self.Configured.then_some(&self.Rules)
            || Confirmation.Target != self.Entry.Identity
            || (Caller.Owner() != Confirmation.Operator
                && !(self.Reaper && matches!(Caller, Caller::LocalOwner)))
            || Caller.Owner() == self.Entry.Identity.PrincipalId
            || !Granted(Caller, &Confirmation.Grants, SandboxAbility::Manage)
        {
            return Err(Unconfirmed());
        }
        Current(Enrollment, Id, &Confirmation)?;
        Ok(Confirmation)
    }

    fn Plan(&self, Action: &SandboxAction) -> Option<SandboxRetirement> {
        if matches!(Action, SandboxAction::Reset | SandboxAction::Destroy) {
            self.Rules.Retirement.clone()
        } else {
            None
        }
    }

    fn Digest(&self, Action: &SandboxAction) -> Result<String> {
        ArmillaryServerPorts::Sandboxes::ActionDigest(
            &self.Entry,
            Action,
            self.Plan(Action).as_ref(),
        )
    }
    fn Check(&self, Caller: &Caller, Op: &SandboxOperation) -> Result<()> {
        let Digest = self.Digest(&Op.Action)?;
        if Op.SandboxId != self.Entry.SandboxId
            || Op.ExpectedGeneration != self.Entry.Identity.Generation
            || Op.PrincipalId != Caller.Owner()
            || Op.ParametersDigest != Digest
        {
            return Err(Unconfirmed());
        }
        ValidateDocument("SandboxOperation", &json!(Op)).map_err(|_| Unconfirmed())
    }

    pub async fn Request(
        &self,
        Caller: &Caller,
        Action: SandboxAction,
    ) -> Result<SandboxOperation> {
        self.RequestWithId(Caller, Action, Id()).await
    }

    pub(super) async fn RequestWithId(
        &self,
        Caller: &Caller,
        Action: SandboxAction,
        OperationId: String,
    ) -> Result<SandboxOperation> {
        self.Manager(Caller).await?;
        self.CheckLifecycle(Caller, &Action).await?;
        let Op = SandboxOperation {
            Id: OperationId,
            SandboxId: self.Entry.SandboxId.clone(),
            PrincipalId: Caller.Owner().into(),
            ExpectedGeneration: self.Entry.Identity.Generation,
            State: State::Pending,
            ParametersDigest: self.Digest(&Action)?,
            Action,
        };
        self.Check(Caller, &Op)?;
        self.Host
            .Store
            .RequestSandboxOperationForMode(&self.Entry, &Op, &self.Rules.Mode)
            .await?;
        Ok(Op)
    }

    pub async fn Cancel(&self, Caller: &Caller, Id: &str) -> Result<()> {
        self.Manager(Caller).await?;
        self.Host
            .Store
            .CancelSandboxOperation(Id, Caller.Owner(), &self.Entry.SandboxId)
            .await
    }

    pub async fn ApproveCurrent(
        &self,
        Caller: &Caller,
        Op: SandboxOperation,
    ) -> Result<SandboxIntent> {
        let Remaining = self
            .Manager(Caller)
            .await?
            .Deadline
            .saturating_duration_since(Instant::now());
        let Window = Duration::from_secs(LimitSandboxApprovalSeconds).min(Remaining / 2);
        self.Approve(Caller, Op, Window).await
    }

    pub async fn Approve(
        &self,
        Caller: &Caller,
        mut Op: SandboxOperation,
        For: Duration,
    ) -> Result<SandboxIntent> {
        Caller.RequireScope(&Scope::ApprovalsWrite)?;
        let Confirmation = self.Manager(Caller).await?;
        self.Check(Caller, &Op)?;
        let Now = Instant::now();
        if Op.State != State::Pending
            || For.is_zero()
            || For > Confirmation.Deadline.saturating_duration_since(Now)
        {
            return Err(Expired());
        }
        Op.State = State::Approved;
        let Deadline = std::time::SystemTime::now()
            .checked_add(For)
            .ok_or_else(Expired)?
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Expired())?;
        let Intent = SandboxIntent {
            Retirement: self.Plan(&Op.Action),
            InstanceId: self.Entry.Identity.InstanceId.clone(),
            Operation: Op,
            ApprovalId: Id(),
            ApprovalExpiresAtUnixMs: Deadline.as_millis().try_into().map_err(|_| Expired())?,
        };
        ValidateDocument("SandboxIntent", &json!(Intent)).map_err(|_| Unconfirmed())?;
        self.Host
            .Store
            .ApproveSandboxOperation(&self.Entry, &Intent, Caller.Owner())
            .await?;
        Ok(Intent)
    }

    /// Commit the claim before touching the transport. If this future is
    /// cancelled, reconciliation will only look up the original operation.
    pub async fn Dispatch(
        &self,
        Caller: &Caller,
        Intent: &SandboxIntent,
    ) -> Result<SandboxReceipt> {
        let Approval = self.Manager(Caller).await?;
        Caller.RequireScope(&Scope::ApprovalsWrite)?;
        self.Check(Caller, &Intent.Operation)?;
        if Intent.Retirement != self.Plan(&Intent.Operation.Action) {
            return Err(Unconfirmed());
        }
        let (Stored, State, _) = self
            .Host
            .Store
            .SandboxDecision(&self.Entry, &Intent.Operation.Id)
            .await?;
        if Stored != *Intent {
            return Err(Unconfirmed());
        }
        if State != State::Approved {
            return self.Recover(&Intent.Operation.Id).await;
        }
        self.CheckLifecycle(Caller, &Intent.Operation.Action)
            .await?;
        if !self
            .Host
            .Store
            .ClaimSandboxOperation(&self.Entry, Intent)
            .await?
        {
            let (Stored, _, _) = self
                .Host
                .Store
                .SandboxDecision(&self.Entry, &Intent.Operation.Id)
                .await?;
            if &Stored != Intent {
                return Err(Unconfirmed());
            }
            return self.Recover(&Intent.Operation.Id).await;
        }
        if Intent.Retirement.is_some() {
            self.Host
                .Workspace
                .Folders
                .Forget(&self.Entry.Identity.DeviceId);
        }
        let Result = async {
            if self.Manager(Caller).await? != Approval {
                return Err(Unconfirmed());
            }
            self.Control.Dispatch(Intent).await
        };
        self.Record(
            Intent,
            tokio::time::timeout_at(Approval.Deadline.min(Budget()), Result).await,
        )
        .await
    }

    async fn Record(
        &self,
        Intent: &SandboxIntent,
        Result: std::result::Result<Result<SandboxReceipt>, tokio::time::error::Elapsed>,
    ) -> Result<SandboxReceipt> {
        let Receipt = match Result {
            Ok(Ok(Value))
                if &Value.Intent == Intent
                    && ValidateDocument("SandboxReceipt", &json!(Value)).is_ok() =>
            {
                Value
            }
            _ => SandboxReceipt {
                Intent: Intent.clone(),
                Outcome: "Unknown".into(),
            },
        };
        self.Host
            .Store
            .FinishSandboxOperation(&self.Entry, &Receipt)
            .await?;
        Ok(Receipt)
    }

    async fn Recover(&self, Id: &str) -> Result<SandboxReceipt> {
        let (Intent, State, Receipt) = self.Host.Store.SandboxDecision(&self.Entry, Id).await?;
        match State {
            State::Succeeded | State::Failed => Receipt
                .filter(|R| R.Intent == Intent)
                .ok_or_else(Unconfirmed),
            State::Dispatched | State::Unknown => {
                self.Record(
                    &Intent,
                    tokio::time::timeout_at(Budget(), self.Control.Receipt(Id)).await,
                )
                .await
            }
            _ => Err(Unconfirmed()),
        }
    }

    /// On restart a read of a receipt is safe even if the operator's
    /// authorization has since expired. It cannot send a new command.
    pub async fn Reconcile(&self) -> Result<Vec<SandboxReceipt>> {
        let mut Results = Vec::new();
        for Id in self
            .Host
            .Store
            .UnresolvedSandboxOperations(&self.Entry)
            .await?
        {
            Results.push(self.Recover(&Id).await?);
        }
        Ok(Results)
    }
}

fn Budget() -> Instant {
    Instant::now() + Duration::from_millis(LimitSandboxManagerRequestMilliseconds)
}

/// Supplied by the trusted host builder. Recovery never dispatches commands.
#[derive(Clone)]
pub struct SandboxRecovery {
    pub Assignment: SandboxAssignment,
    pub Control: Arc<dyn Control>,
}

pub(crate) async fn Recover(Host: &Arc<Host>, Bindings: Vec<SandboxRecovery>) -> Result<()> {
    if Bindings.len() > LimitSandboxInventoryEntries as usize {
        return Err(Unconfirmed());
    }
    let mut Ids = BTreeSet::new();
    let mut Controllers = Vec::new();
    for Binding in Bindings {
        if !Ids.insert(Binding.Assignment.SandboxId.clone()) {
            return Err(Unconfirmed());
        }
        Controllers.push(SandboxController::New(
            Host.clone(),
            Binding.Assignment,
            Binding.Control,
        )?);
    }
    // No work for hosts with no explicit assignments. A missing manager
    // returns an unknown receipt, leaving just that assignment frozen.
    for Controller in Controllers {
        Controller.Reconcile().await?;
    }
    Ok(())
}
