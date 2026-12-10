//! Ordered effects and bounded, contiguous read batches. No executor-specific locks.
use crate::Hooks::HookVerdict;
use crate::*;
use ArmillaryKernel::ToolDispatch::{Completion, ExecutionPort, FailureResult, PreparedCall};

const MAX_PARALLEL_READS: usize = 8;

enum Admitted {
    Saved(Box<ToolResult>),
    Invoke(Option<Box<ToolPreview>>),
    Rejected(Box<ToolResult>),
}

/// A call's durable result, with the failure behind it and what its hooks say.
struct Invoked {
    result: ToolResult,
    failure: Option<Fault>,
    notices: Vec<HookNotice>,
}
impl Invoked {
    /// A result this batch did not produce by invoking the tool.
    fn settled(result: ToolResult) -> Self {
        Self {
            result,
            failure: None,
            notices: vec![],
        }
    }
}

impl Runtime {
    fn pinnedSpec(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if !context
            .snapshot
            .recipe
            .permissions
            .allowedTools
            .contains(&call.name)
        {
            return Err(Fault::new(
                "permission.denied",
                "Tool is not allowed by the recipe",
            ));
        }
        let pinned = pinnedDefinition(context, call);
        if let Some(pinned) = pinned {
            pinned.attributes.requireApproval(
                &call.name,
                &context.snapshot.recipe.permissions.requireApproval,
            )?;
        }
        let current = self.tools.validateFor(context, call)?;
        if pinned != Some(&current) {
            return Err(Fault::new(
                "tool.definitionChanged",
                "Tool no longer matches the Session snapshot",
            ));
        }
        Ok(current)
    }

    pub(crate) async fn executeCalls(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        calls: &[ToolCall],
    ) -> Result<()> {
        self.executeCallsWithFailures(context, journal, calls)
            .await
            .map(|_| ())
    }
    pub(crate) async fn executeCallsWithFailures(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        calls: &[ToolCall],
    ) -> Result<Vec<Fault>> {
        self.executeBatch(context, journal, calls, None, None).await
    }
    pub(crate) async fn executeWorkflowCall(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        call: &ToolCall,
        workflow: &WorkflowRunInput,
        parkedCall: Option<&str>,
    ) -> Result<()> {
        self.executeBatch(
            context,
            journal,
            std::slice::from_ref(call),
            Some(workflow),
            parkedCall,
        )
        .await
        .map(|_| ())
    }
    pub(crate) async fn executeBatch(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        calls: &[ToolCall],
        submission: Option<&WorkflowRunInput>,
        parkedCall: Option<&str>,
    ) -> Result<Vec<Fault>> {
        let mut failures = Vec::new();
        let mut notices = Vec::new();
        let mut next = 0;
        while next < calls.len() {
            context.control.safePoint(journal).await?;
            let start = next;
            let readOnly = |call: &ToolCall| {
                self.pinnedSpec(context, call)
                    .is_ok_and(|spec| spec.sideEffect == SideEffect::None)
            };
            next += 1;
            if readOnly(&calls[start]) {
                while next < calls.len()
                    && next - start < MAX_PARALLEL_READS
                    && readOnly(&calls[next])
                {
                    next += 1;
                }
            }
            let mut admitted = Vec::new();
            for call in &calls[start..next] {
                context.control.safePoint(journal).await?;
                if let Some(result) = journal.savedCall(call).await? {
                    admitted.push(Admitted::Saved(Box::new(result)));
                    continue;
                }
                let attributes = recordedAttributes(context, call);
                let prepared = match self.pinnedSpec(context, call) {
                    Err(error) => Err(error),
                    Ok(spec)
                        if spec.sideEffect != SideEffect::None && journal.planning().await? =>
                    {
                        Err(Fault::new(
                            "permission.planMode",
                            "Plan mode is on; present the plan with ExitPlanMode first",
                        ))
                    }
                    Ok(_) => self.prepareCall(context, call).await?,
                };
                let decision = match prepared {
                    Err(error) => Err(error),
                    Ok((preview, hook)) => {
                        if let Some(value) = &preview {
                            validatePreview(value)?;
                        }
                        let confirmation = submission.and_then(|w| w.confirmationDigest.as_ref());
                        if let Some(expected) = confirmation {
                            let Some(ToolPreview::Job(plan)) = &preview else {
                                return Err(Fault::new(
                                    "job.preview",
                                    "Workflow confirmation requires a Job plan",
                                ));
                            };
                            let current = crate::Engine::workflowConfirmation(
                                &context.sessionId,
                                &context.workspaceId,
                                context.snapshot.workspaceFingerprint.as_deref(),
                                plan,
                            );
                            crate::Engine::checkWorkflowConfirmation(expected, &current)?;
                        }
                        let approved = context
                            .snapshot
                            .recipe
                            .permissions
                            .requireApproval
                            .contains(&call.name);
                        if (approved && confirmation.is_none())
                            || hook.is_some()
                            || parkedCall == Some(call.id.as_str())
                        {
                            let mut reviewed = preview;
                            loop {
                                let hook = hook.as_ref();
                                let judgment =
                                    if journal.judges(call, reviewed.as_ref(), hook).await? {
                                        Some(
                                            self.judge(context, journal, call, reviewed.as_ref())
                                                .await?,
                                        )
                                    } else {
                                        None
                                    };
                                if !journal
                                    .approvalForTurn(
                                        context,
                                        calls,
                                        call,
                                        reviewed.as_ref(),
                                        &attributes,
                                        ApprovalNotes {
                                            hook,
                                            judgment: judgment.as_ref(),
                                        },
                                    )
                                    .await?
                                {
                                    break Err(Fault::new(
                                        "permission.denied",
                                        "Tool approval was denied",
                                    ));
                                }
                                if reviewed.is_none() {
                                    break Ok(None);
                                }
                                match self.tools.prepare(context, call).await {
                                    Ok(fresh) if fresh == reviewed => break Ok(fresh),
                                    Ok(Some(fresh)) => {
                                        validatePreview(&fresh)?;
                                        reviewed = Some(fresh);
                                    }
                                    Ok(None) => {
                                        break Err(Fault::new(
                                            "approval.previewMismatch",
                                            "Approved preview is no longer available",
                                        ));
                                    }
                                    Err(error) => break Err(error),
                                }
                            }
                        } else {
                            Ok(preview)
                        }
                    }
                };
                admitted.push(match decision {
                    Ok(preview) => Admitted::Invoke(preview.map(Box::new)),
                    Err(error) => Admitted::Rejected(Box::new(
                        reject(journal, call, error, &attributes).await?,
                    )),
                });
            }
            // Each future saves its result before join_all waits for slower siblings.
            // Only this read batch overlaps; effects each occupy their own batch.
            let jobs =
                calls[start..next]
                    .iter()
                    .zip(admitted)
                    .map(|(call, admission)| async move {
                        match admission {
                            Admitted::Rejected(result) | Admitted::Saved(result) => {
                                Ok(Invoked::settled(*result))
                            }
                            Admitted::Invoke(preview) => {
                                self.invokeOne(context, journal, call, preview.as_deref())
                                    .await
                            }
                        }
                    });
            let outcomes = futures_util::future::join_all(jobs).await;
            if let Some(error) = outcomes.iter().find_map(|outcome| outcome.as_ref().err()) {
                // Recovery must fill the missing result before later siblings enter
                // the transcript. Their confirmed results are already durable.
                return Err(error.clone());
            }
            for outcome in outcomes {
                let outcome = outcome?;
                if submission.is_none() {
                    journal.finishCall(&outcome.result).await?;
                }
                failures.extend(outcome.failure);
                notices.extend(outcome.notices);
            }
        }
        // Results stay contiguous after the calls; what hooks say follows them.
        self.appendNotices(context, journal, &notices).await?;
        Ok(failures)
    }

    /// Puts an allowed call to the hooks, then prepares it. The outer error ends
    /// the execution; the inner one is the call's result.
    async fn prepareCall(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Result<(Option<ToolPreview>, Option<HookNotice>)>> {
        let hook = match self.hooks.preToolUse(context, call).await? {
            HookVerdict::Refuse(fault) => return Ok(Err(fault)),
            HookVerdict::Ask(notice) => Some(notice),
            HookVerdict::Proceed => None,
        };
        Ok(self
            .tools
            .prepare(context, call)
            .await
            .map(|preview| (preview, hook)))
    }

    async fn invokeOne(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
    ) -> Result<Invoked> {
        context.control.safePoint(journal).await?;
        // Approval and pause can take arbitrarily long: never trust earlier validation.
        let spec = match self.pinnedSpec(context, call) {
            Ok(spec) => spec,
            Err(error) => {
                return reject(journal, call, error, &recordedAttributes(context, call))
                    .await
                    .map(Invoked::settled);
            }
        };
        let port = JournalDispatch {
            Runtime: self,
            Context: context,
            Journal: journal,
        };
        let prepared = PreparedCall {
            Call: call,
            Definition: &spec,
            Preview: preview,
        };
        let (result, failure) = match prepared.Dispatch(&port).await? {
            Completion::Replay(saved) => return Ok(Invoked::settled(saved)),
            Completion::Executed { Result, Failure } => (Result, Failure),
        };
        let notices = self.hooks.postToolUse(context, call, &result).await?;
        Ok(Invoked {
            result,
            failure,
            notices,
        })
    }
}

fn pinnedDefinition<'a>(context: &'a SessionContext, call: &ToolCall) -> Option<&'a ToolSpec> {
    context
        .snapshot
        .toolDefinitions
        .iter()
        .find(|spec| spec.name == call.name)
}

/// The attributes a call is recorded with: those of its pinned definition, or
/// the plain ones under its own name when the Session pins no such tool.
fn recordedAttributes(context: &SessionContext, call: &ToolCall) -> ToolAttributes {
    pinnedDefinition(context, call).map_or_else(
        || ToolAttributePolicy::plain(&call.name),
        |spec| spec.attributes.clone(),
    )
}

struct JournalDispatch<'a> {
    Runtime: &'a Runtime,
    Context: &'a SessionContext,
    Journal: &'a dyn Journal,
}
impl ExecutionPort for JournalDispatch<'_> {
    async fn Begin(&self, Prepared: &PreparedCall<'_>) -> Result<Option<ToolResult>> {
        self.Journal
            .beginPreparedCall(
                Prepared.Call,
                &Prepared.Definition.sideEffect,
                Prepared.Preview,
                &Prepared.Definition.attributes,
            )
            .await
    }
    async fn BeforeDriver(&self) -> Result<()> {
        self.Context.control.safePoint(self.Journal).await
    }
    async fn Invoke(&self, Prepared: &PreparedCall<'_>) -> Result<ToolResult> {
        self.Runtime
            .tools
            .invokePrepared(self.Context, Prepared.Call, Prepared.Preview, self.Journal)
            .await
    }
    fn RequiresReconciliation(&self, Definition: &ToolSpec) -> bool {
        self.Journal
            .requiresEffectReconciliation(&Definition.sideEffect)
    }
    async fn Record(&self, Result: &ToolResult) -> crate::Result<()> {
        self.Journal.recordCallResult(Result).await
    }
}

async fn reject(
    journal: &dyn Journal,
    call: &ToolCall,
    error: Fault,
    attributes: &ToolAttributes,
) -> Result<ToolResult> {
    let result = FailureResult(call, error);
    journal.recordRejection(call, &result, attributes).await?;
    Ok(result)
}
