//! Decision authority and receipts. The Store commits each decision and grant atomically.
use crate::Api::ValidateInput;
use crate::*;

pub(crate) mod ApprovalModes;
pub(crate) mod PermissionRules;

pub struct ApprovalService {
    Store: Store,
    Identity: Arc<IdentityService>,
    Jobs: Option<Arc<JobManager>>,
}
impl ApprovalService {
    pub(super) fn New(
        Store: Store,
        Identity: Arc<IdentityService>,
        Jobs: Option<Arc<JobManager>>,
    ) -> Self {
        Self {
            Store,
            Identity,
            Jobs,
        }
    }
}
impl ApprovalService {
    pub async fn DecideApproval(
        &self,
        Caller: &Caller,
        Approval: &str,
        Decision: &str,
    ) -> Result<ApprovalView> {
        self.Identity.ReachApproval(Caller, Approval).await?;
        self.DecidePreparedApproval(Caller, Approval, Decision, None)
            .await
    }
    pub async fn DecidePreparedApproval(
        &self,
        Caller: &Caller,
        Approval: &str,
        Decision: &str,
        PreviewDigest: Option<&str>,
    ) -> Result<ApprovalView> {
        self.Decide(
            Caller,
            Approval,
            &ApprovalDecision {
                Decision: Decision.into(),
                PreviewDigest: PreviewDigest.map(str::to_owned),
                Remember: None,
                Answers: None,
            },
        )
        .await
    }
    /// Decides a request; `remember` also stores the rules it suggested.
    pub async fn Decide(
        &self,
        Caller: &Caller,
        Approval: &str,
        Request: &ApprovalDecision,
    ) -> Result<ApprovalView> {
        if !Caller.HasScope(&Scope::ApprovalsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Deciding an approval requires approvals:write",
            ));
        }
        self.Identity.ReachApproval(Caller, Approval).await?;
        ValidateInput("ApprovalDecision", Request)?;
        let Grant = crate::PermissionRules::Grant(Caller, Request)?;
        ArmillaryStore::WithCommandActor(
            Caller.Actor(),
            self.Store.DecideGrantingApproval(
                Approval,
                &Request.Decision,
                Request.PreviewDigest.as_deref(),
                Grant.as_ref(),
                Request.Answers.as_ref(),
            ),
        )
        .await
    }
    /// Resolves the Run's calls of unknown outcome.
    pub async fn ResolveRun(
        &self,
        Caller: &Caller,
        Run: &str,
        Resolution: &RunResolution,
    ) -> Result<RunView> {
        self.Identity.ReachRun(Caller, Run).await?;
        ValidateInput("RunResolution", Resolution)?;
        ArmillaryStore::WithCommandActor(
            Caller.Actor(),
            self.Store
                .ResolveRun(Run, &Resolution.Outcome, Resolution.Note.as_deref()),
        )
        .await
    }
    pub async fn Reconcile(
        &self,
        Caller: &Caller,
        Run: &str,
        Result: &ToolResult,
        Note: &str,
    ) -> Result<RunView> {
        self.Identity.ReachRun(Caller, Run).await?;
        ValidateInput("ToolResult", Result)?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store.Reconcile(Run, Result, Note).await
        })
        .await
    }
    pub async fn ReconcileWorkflowActivity(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
        Sequence: u64,
        Request: &WorkflowReconcileRequest,
    ) -> Result<WorkflowActivity> {
        self.Identity.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store
                .ReconcileWorkflowActivity(Session, Job, Sequence, Request)
                .await
        })
        .await
    }
    pub async fn ReconcileJob(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        Request: &JobReconcileRequest,
    ) -> Result<JobView> {
        self.Identity.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            let Job = self.Store.ReconcileJob(Session, Id, Request).await?;
            if let Some(Manager) = &self.Jobs {
                Manager.ReleaseFinishedPermit(Id).await?;
            }
            Ok(Job)
        })
        .await
    }
    pub async fn RunEffect(
        &self,
        Caller: &Caller,
        Run: &str,
        Call: &str,
    ) -> Result<RunEffectReceipt> {
        if !Caller.HasScope(&Scope::SessionsRead) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Reading effect receipts requires sessions:read",
            ));
        }
        self.Identity.ReachRun(Caller, Run).await?;
        self.Store.RunEffect(Run, Call).await
    }
    pub async fn ReconcileAgent(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Key: &str,
        Request: &AgentReconcileRequest,
    ) -> Result<AgentExecution> {
        self.Identity.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store
                .ReconcileAgentActivityKeyed(Session, Agent, Execution, Key, Request)
                .await?;
            self.Store.AgentExecution(Session, Agent, Execution).await
        })
        .await
    }
    pub async fn AgentApproval(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Id: &str,
    ) -> Result<AgentApprovalView> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store
            .AgentApproval(Session, Agent, Execution, Id)
            .await
    }
    pub async fn DecideAgentApproval(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Id: &str,
        Request: &ApprovalDecision,
    ) -> Result<AgentApprovalView> {
        if !Caller.HasScope(&Scope::ApprovalsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Deciding an approval requires approvals:write",
            ));
        }
        self.Identity.Reach(Caller, Session).await?;
        ArmillaryProtocol::ValidateDocument("ApprovalDecision", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let Grant = crate::PermissionRules::Grant(Caller, Request)?;
        ArmillaryStore::WithCommandActor(
            Caller.Actor(),
            self.Store
                .DecideAgentApproval(Session, Agent, Execution, Id, Request, Grant.as_ref()),
        )
        .await
    }
}
