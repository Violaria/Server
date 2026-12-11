//! Trusted Host entry points for preparing and reading Run effects.
use crate::*;
use std::borrow::Cow;

pub(super) fn WorkflowInput(Selector: &WorkflowRunInput) -> Value {
    json!({"Workflow":Selector.Workflow,"Input":Selector.Input})
}

impl Host {
    pub(super) fn WorkflowTrial<'a>(
        &self,
        Snapshot: &'a SessionSnapshot,
        Selector: Option<&WorkflowRunInput>,
    ) -> Result<Cow<'a, SessionSnapshot>> {
        let Some((Selector, Candidate)) =
            Selector.and_then(|S| S.Candidate.as_ref().map(|C| (S, C)))
        else {
            return Ok(Cow::Borrowed(Snapshot));
        };
        if !crate::Jobs::SubmissionAllowed(&Snapshot.Recipe.Permissions) {
            return Err(Fault::New(
                "Workflow.Permission",
                "This Session does not grant StartJob",
            ));
        }
        let mut Frozen = Snapshot.clone();
        let Bindings = Frozen.WorkflowDefinitions.get_or_insert_with(BTreeMap::new);
        if Bindings.contains_key(&Selector.Workflow) {
            return Err(Fault::New(
                "Workflow.Alias",
                "Trial alias already belongs to a pinned binding",
            ));
        }
        Bindings.insert(Selector.Workflow.clone(), Candidate.clone());
        self.Workflows.ValidateSnapshot(&Frozen)?;
        Frozen.ToolDefinitions = self.PinnedTools(&Frozen);
        Ok(Cow::Owned(Frozen))
    }

    pub(super) fn WorkflowPreview(
        &self,
        Session: &str,
        View: &SessionView,
        Snapshot: &SessionSnapshot,
        Selector: &WorkflowRunInput,
    ) -> Result<WorkflowSubmissionPreview> {
        if !crate::Jobs::SubmissionAllowed(&Snapshot.Recipe.Permissions) {
            return Err(Fault::New(
                "Workflow.Permission",
                "This Session does not grant StartJob",
            ));
        }
        let Job = crate::Workflows::WorkflowJob(self.Workflows.clone())
            .Plan(Snapshot, &WorkflowInput(Selector))?;
        let Plan = ArmillaryCore::PreparedJob(Job);
        let ConfirmationDigest = ArmillaryCore::Engine::WorkflowConfirmation(
            Session,
            &View.WorkspaceId,
            Snapshot.WorkspaceFingerprint.as_deref(),
            &Plan,
        );
        Ok(WorkflowSubmissionPreview {
            WorkspaceId: View.WorkspaceId.clone(),
            Plan,
            ConfirmationDigest,
        })
    }

    pub async fn PreviewWorkflowSubmission(
        &self,
        Caller: &Caller,
        Session: &str,
        Selector: &WorkflowRunInput,
    ) -> Result<WorkflowSubmissionPreview> {
        if !Caller.HasScope(&Scope::SessionsWrite)
            || (Selector.Candidate.is_some()
                && !(Caller.HasScope(&Scope::ConfigurationWrite)
                    && Caller.HasScope(&Scope::SessionsRead)))
        {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Missing workflow submission scopes",
            ));
        }
        ArmillaryProtocol::ValidateDocument("WorkflowRunInput", &json!(Selector))
            .map_err(|E| Fault::New("Request.Invalid", E))?;
        let View = self.Reach(Caller, Session).await?;
        let Snapshot = if let Some(Head) = self.Store.FamilyHead(&View.Recipe).await? {
            self.FreezeSession(
                Caller,
                Session,
                &Head,
                &View.WorkspaceId,
                View.Model.as_ref().map(|M| M.Id.as_str()),
                View.Controls.as_ref(),
            )
            .await?
            .0
        } else {
            let Snapshot = self.Store.SessionSnapshot(Session).await?;
            self.CheckFrozenSession(Session, &View, &Snapshot).await?;
            Snapshot
        };
        let Trial = self.WorkflowTrial(&Snapshot, Some(Selector))?;
        self.WorkflowPreview(Session, &View, Trial.as_ref(), Selector)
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
        self.ReachRun(Caller, Run).await?;
        self.Store.RunEffect(Run, Call).await
    }
}
