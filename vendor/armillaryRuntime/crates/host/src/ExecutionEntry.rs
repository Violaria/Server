//! Trusted Host entry points for preparing and reading Run effects.
use crate::*;
use std::borrow::Cow;

pub(super) fn workflowInput(selector: &WorkflowRunInput) -> Value {
    json!({"workflow":selector.workflow,"input":selector.input})
}

impl Host {
    pub(super) fn workflowTrial<'a>(
        &self,
        snapshot: &'a SessionSnapshot,
        selector: Option<&WorkflowRunInput>,
    ) -> Result<Cow<'a, SessionSnapshot>> {
        let Some((selector, candidate)) =
            selector.and_then(|s| s.candidate.as_ref().map(|c| (s, c)))
        else {
            return Ok(Cow::Borrowed(snapshot));
        };
        if !crate::Jobs::submissionAllowed(&snapshot.recipe.permissions) {
            return Err(Fault::new(
                "workflow.permission",
                "This Session does not grant StartJob",
            ));
        }
        let mut frozen = snapshot.clone();
        let bindings = frozen.workflowDefinitions.get_or_insert_with(BTreeMap::new);
        if bindings.contains_key(&selector.workflow) {
            return Err(Fault::new(
                "workflow.alias",
                "Trial alias already belongs to a pinned binding",
            ));
        }
        bindings.insert(selector.workflow.clone(), candidate.clone());
        self.workflows.validateSnapshot(&frozen)?;
        frozen.toolDefinitions = self.pinnedTools(&frozen);
        Ok(Cow::Owned(frozen))
    }

    pub(super) fn workflowPreview(
        &self,
        session: &str,
        view: &SessionView,
        snapshot: &SessionSnapshot,
        selector: &WorkflowRunInput,
    ) -> Result<WorkflowSubmissionPreview> {
        if !crate::Jobs::submissionAllowed(&snapshot.recipe.permissions) {
            return Err(Fault::new(
                "workflow.permission",
                "This Session does not grant StartJob",
            ));
        }
        let job = crate::Workflows::WorkflowJob(self.workflows.clone())
            .plan(snapshot, &workflowInput(selector))?;
        let plan = ArmillaryCore::preparedJob(job);
        let confirmationDigest = ArmillaryCore::Engine::workflowConfirmation(
            session,
            &view.workspaceId,
            snapshot.workspaceFingerprint.as_deref(),
            &plan,
        );
        Ok(WorkflowSubmissionPreview {
            workspaceId: view.workspaceId.clone(),
            plan,
            confirmationDigest,
        })
    }

    pub async fn previewWorkflowSubmission(
        &self,
        caller: &Caller,
        session: &str,
        selector: &WorkflowRunInput,
    ) -> Result<WorkflowSubmissionPreview> {
        if !caller.hasScope(&Scope::SessionsWrite)
            || (selector.candidate.is_some()
                && !(caller.hasScope(&Scope::ConfigurationWrite)
                    && caller.hasScope(&Scope::SessionsRead)))
        {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Missing workflow submission scopes",
            ));
        }
        ArmillaryProtocol::ValidateDocument("WorkflowRunInput", &json!(selector))
            .map_err(|e| Fault::new("request.invalid", e))?;
        let view = self.reach(caller, session).await?;
        let snapshot = if let Some(head) = self.store.familyHead(&view.recipe).await? {
            self.freezeSession(
                caller,
                session,
                &head,
                &view.workspaceId,
                view.model.as_ref().map(|m| m.id.as_str()),
                view.controls.as_ref(),
            )
            .await?
            .0
        } else {
            let snapshot = self.store.sessionSnapshot(session).await?;
            self.checkFrozenSession(session, &view, &snapshot).await?;
            snapshot
        };
        let trial = self.workflowTrial(&snapshot, Some(selector))?;
        self.workflowPreview(session, &view, trial.as_ref(), selector)
    }
    pub async fn runEffect(
        &self,
        caller: &Caller,
        run: &str,
        call: &str,
    ) -> Result<RunEffectReceipt> {
        if !caller.hasScope(&Scope::SessionsRead) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Reading effect receipts requires sessions:read",
            ));
        }
        self.reachRun(caller, run).await?;
        self.store.runEffect(run, call).await
    }
}
