//! Ordered effects and bounded, contiguous read batches. No executor-specific locks.
use crate::Hooks::HookVerdict;
use crate::*;
use ArmillaryKernel::Attempts::{Attempt, ReceiptPort};
use ArmillaryKernel::ToolDispatch::{Completion, ExecutionPort, FailureResult, PreparedCall};

use ArmillaryKernel::Limits::MaxParallelReads;

enum Admitted {
    Saved(Box<ToolResult>),
    Invoke(Option<Box<ToolPreview>>),
    Rejected(Box<ToolResult>),
}

/// A call's durable result, with the failure behind it and what its hooks say.
struct Invoked {
    Result: ToolResult,
    Failure: Option<Fault>,
    Notices: Vec<HookNotice>,
}
impl Invoked {
    /// A result this batch did not produce by invoking the tool.
    fn Settled(Result: ToolResult) -> Self {
        Self {
            Result,
            Failure: None,
            Notices: vec![],
        }
    }
}

impl Runtime {
    fn PinnedSpec(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if !Context
            .Snapshot
            .Recipe
            .Permissions
            .AllowedTools
            .contains(&Call.Name)
        {
            return Err(Fault::New(
                "Permission.Denied",
                "Tool is not allowed by the recipe",
            ));
        }
        let Pinned = PinnedDefinition(Context, Call);
        if let Some(Pinned) = Pinned {
            Pinned.Attributes.RequireApproval(
                &Call.Name,
                &Context.Snapshot.Recipe.Permissions.RequireApproval,
            )?;
        }
        let Current = self.Tools.ValidateFor(Context, Call)?;
        if Pinned != Some(&Current) {
            return Err(Fault::New(
                "Tool.DefinitionChanged",
                "Tool no longer matches the Session snapshot",
            ));
        }
        Ok(Current)
    }

    pub async fn ExecuteCalls(
        &self,
        Context: &SessionContext,
        Journal: &dyn ToolJournal,
        Calls: &[ToolCall],
    ) -> Result<()> {
        self.ExecuteCallsWithFailures(Context, Journal, Calls)
            .await
            .map(|_| ())
    }
    pub(crate) async fn ExecuteCallsWithFailures(
        &self,
        Context: &SessionContext,
        Journal: &dyn ToolJournal,
        Calls: &[ToolCall],
    ) -> Result<Vec<Fault>> {
        self.ExecuteBatch(Context, Journal, Calls, None, None).await
    }
    pub async fn ExecuteWorkflowCall(
        &self,
        Context: &SessionContext,
        Journal: &dyn ToolJournal,
        Call: &ToolCall,
        Workflow: &WorkflowRunInput,
        ParkedCall: Option<&str>,
    ) -> Result<()> {
        self.ExecuteBatch(
            Context,
            Journal,
            std::slice::from_ref(Call),
            Some(Workflow),
            ParkedCall,
        )
        .await
        .map(|_| ())
    }
    pub async fn ExecuteBatch(
        &self,
        Context: &SessionContext,
        Journal: &dyn ToolJournal,
        Calls: &[ToolCall],
        Submission: Option<&WorkflowRunInput>,
        ParkedCall: Option<&str>,
    ) -> Result<Vec<Fault>> {
        let mut Failures = Vec::new();
        let mut Notices = Vec::new();
        let mut Next = 0;
        while Next < Calls.len() {
            Context.Control.SafePoint(Journal).await?;
            let Start = Next;
            let ReadOnly = |Call: &ToolCall| {
                self.PinnedSpec(Context, Call)
                    .is_ok_and(|Spec| Spec.SideEffect == SideEffect::None)
            };
            Next += 1;
            if ReadOnly(&Calls[Start]) {
                while Next < Calls.len()
                    && Next - Start < MaxParallelReads
                    && ReadOnly(&Calls[Next])
                {
                    Next += 1;
                }
            }
            let mut Admitted = Vec::new();
            for Call in &Calls[Start..Next] {
                Context.Control.SafePoint(Journal).await?;
                if let Some(Result) = Journal.SavedCall(Call).await? {
                    Admitted.push(Admitted::Saved(Box::new(Result)));
                    continue;
                }
                let Attributes = RecordedAttributes(Context, Call);
                let Prepared = match self.PinnedSpec(Context, Call) {
                    Err(Error) => Err(Error),
                    Ok(Spec)
                        if Spec.SideEffect != SideEffect::None && Journal.Planning().await? =>
                    {
                        Err(Fault::New(
                            "Permission.PlanMode",
                            "Plan mode is on; present the plan with ExitPlanMode first",
                        ))
                    }
                    Ok(_) => self.PrepareCall(Context, Call).await?,
                };
                let Decision = match Prepared {
                    Err(Error) => Err(Error),
                    Ok((Preview, Hook)) => {
                        if let Some(Value) = &Preview {
                            ValidatePreview(Value)?;
                        }
                        let Confirmation = Submission.and_then(|W| W.ConfirmationDigest.as_ref());
                        if let Some(Expected) = Confirmation {
                            let Some(ToolPreview::Job(Plan)) = &Preview else {
                                return Err(Fault::New(
                                    "Job.Preview",
                                    "Workflow confirmation requires a Job plan",
                                ));
                            };
                            let Current = crate::RunPolicy::WorkflowConfirmation(
                                &Context.SessionId,
                                &Context.WorkspaceId,
                                Context.Snapshot.WorkspaceFingerprint.as_deref(),
                                Plan,
                            );
                            crate::RunPolicy::CheckWorkflowConfirmation(Expected, &Current)?;
                        }
                        let Approved = Context
                            .Snapshot
                            .Recipe
                            .Permissions
                            .RequireApproval
                            .contains(&Call.Name);
                        if (Approved && Confirmation.is_none())
                            || Hook.is_some()
                            || ParkedCall == Some(Call.Id.as_str())
                        {
                            let mut Reviewed = Preview;
                            loop {
                                let Hook = Hook.as_ref();
                                let Judgment = if let Some(Sampling) = Journal
                                    .JudgmentSampling(Call, Reviewed.as_ref(), Hook)
                                    .await?
                                {
                                    Some(
                                        self.Judge(Context, Sampling, Call, Reviewed.as_ref())
                                            .await?,
                                    )
                                } else {
                                    None
                                };
                                if !Journal
                                    .ApprovalForTurn(
                                        Context,
                                        Calls,
                                        Call,
                                        Reviewed.as_ref(),
                                        &Attributes,
                                        ApprovalNotes {
                                            Hook,
                                            Judgment: Judgment.as_ref(),
                                        },
                                    )
                                    .await?
                                {
                                    break Err(Fault::New(
                                        "Permission.Denied",
                                        "Tool approval was denied",
                                    ));
                                }
                                if Reviewed.is_none() {
                                    break Ok(None);
                                }
                                match self.Tools.Prepare(Context, Call).await {
                                    Ok(Fresh) if Fresh == Reviewed => break Ok(Fresh),
                                    Ok(Some(Fresh)) => {
                                        ValidatePreview(&Fresh)?;
                                        Reviewed = Some(Fresh);
                                    }
                                    Ok(None) => {
                                        break Err(Fault::New(
                                            "Approval.PreviewMismatch",
                                            "Approved preview is no longer available",
                                        ));
                                    }
                                    Err(Error) => break Err(Error),
                                }
                            }
                        } else {
                            Ok(Preview)
                        }
                    }
                };
                Admitted.push(match Decision {
                    Ok(Preview) => Admitted::Invoke(Preview.map(Box::new)),
                    Err(Error) => Admitted::Rejected(Box::new(
                        Reject(Journal, Call, Error, &Attributes).await?,
                    )),
                });
            }
            // Each future saves its result before join_all waits for slower siblings.
            // Only this read batch overlaps; effects each occupy their own batch.
            let Jobs =
                Calls[Start..Next]
                    .iter()
                    .zip(Admitted)
                    .map(|(Call, Admission)| async move {
                        match Admission {
                            Admitted::Rejected(Result) | Admitted::Saved(Result) => {
                                Ok(Invoked::Settled(*Result))
                            }
                            Admitted::Invoke(Preview) => {
                                self.InvokeOne(Context, Journal, Call, Preview.as_deref())
                                    .await
                            }
                        }
                    });
            let Outcomes = futures_util::future::join_all(Jobs).await;
            if let Some(Error) = Outcomes.iter().find_map(|Outcome| Outcome.as_ref().err()) {
                // Recovery must fill the missing result before later siblings enter
                // the transcript. Their confirmed results are already durable.
                return Err(Error.clone());
            }
            for Outcome in Outcomes {
                let Outcome = Outcome?;
                if Submission.is_none() {
                    Journal.FinishCall(&Outcome.Result).await?;
                }
                Failures.extend(Outcome.Failure);
                Notices.extend(Outcome.Notices);
            }
        }
        // Results stay contiguous after the calls; what hooks say follows them.
        self.AppendNotices(Context, Journal, &Notices).await?;
        Ok(Failures)
    }

    /// Puts an allowed call to the hooks, then prepares it. The outer error ends
    /// the execution; the inner one is the call's result.
    async fn PrepareCall(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Result<(Option<ToolPreview>, Option<HookNotice>)>> {
        let Hook = match self.Hooks.PreToolUse(Context, Call).await? {
            HookVerdict::Refuse(Fault) => return Ok(Err(Fault)),
            HookVerdict::Ask(Notice) => Some(Notice),
            HookVerdict::Proceed => None,
        };
        Ok(self
            .Tools
            .Prepare(Context, Call)
            .await
            .map(|Preview| (Preview, Hook)))
    }

    async fn InvokeOne(
        &self,
        Context: &SessionContext,
        Journal: &dyn ToolJournal,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
    ) -> Result<Invoked> {
        Context.Control.SafePoint(Journal).await?;
        // Approval and pause can take arbitrarily long: never trust earlier validation.
        let Spec = match self.PinnedSpec(Context, Call) {
            Ok(Spec) => Spec,
            Err(Error) => {
                return Reject(Journal, Call, Error, &RecordedAttributes(Context, Call))
                    .await
                    .map(Invoked::Settled);
            }
        };
        let Port = JournalDispatch {
            Runtime: self,
            Context,
            Journal,
        };
        let Prepared = PreparedCall {
            Call,
            Definition: &Spec,
            Preview,
        };
        let (Result, Failure) = match Prepared.Dispatch(&Port).await? {
            Completion::Replay(Saved) => return Ok(Invoked::Settled(Saved)),
            Completion::Executed { Result, Failure } => (Result, Failure),
        };
        let Notices = self.Hooks.PostToolUse(Context, Call, &Result).await?;
        Ok(Invoked {
            Result,
            Failure,
            Notices,
        })
    }
}

fn PinnedDefinition<'a>(Context: &'a SessionContext, Call: &ToolCall) -> Option<&'a ToolSpec> {
    Context
        .Snapshot
        .ToolDefinitions
        .iter()
        .find(|Spec| Spec.Name == Call.Name)
}

/// The attributes a call is recorded with: those of its pinned definition, or
/// the plain ones under its own name when the Session pins no such tool.
fn RecordedAttributes(Context: &SessionContext, Call: &ToolCall) -> ToolAttributes {
    PinnedDefinition(Context, Call).map_or_else(
        || ToolAttributePolicy::Plain(&Call.Name),
        |Spec| Spec.Attributes.clone(),
    )
}

struct JournalDispatch<'a> {
    Runtime: &'a Runtime,
    Context: &'a SessionContext,
    Journal: &'a dyn ToolJournal,
}
impl ReceiptPort<PreparedCall<'_>> for JournalDispatch<'_> {
    type Reply = ToolResult;
    type Error = Fault;
    async fn Begin(&self, Prepared: &PreparedCall<'_>) -> Result<Attempt<ToolResult, Fault>> {
        match self
            .Journal
            .BeginPreparedCall(
                Prepared.Call,
                &Prepared.Definition.SideEffect,
                Prepared.Preview,
                &Prepared.Definition.Attributes,
            )
            .await
        {
            Ok(Some(Saved)) => Ok(Attempt::Completed(Saved)),
            Ok(None) => Ok(Attempt::Registered),
            Err(Error) if Error.Code == "Tool.PendingEffect" => Ok(Attempt::Unknown(Error)),
            Err(Error) if Error.Code == "Approval.Expired" || Error.Code.starts_with("Auth.") => {
                Ok(Attempt::NotExecuted(Error))
            }
            Err(Error) => Err(Error),
        }
    }
    async fn Record(&self, _: &PreparedCall<'_>, Result: &ToolResult) -> crate::Result<()> {
        self.Journal.RecordCallResult(Result).await
    }
}

impl ExecutionPort for JournalDispatch<'_> {
    async fn BeforeDriver(&self) -> Result<()> {
        self.Context.Control.SafePoint(self.Journal).await
    }
    async fn Invoke(&self, Prepared: &PreparedCall<'_>) -> Result<ToolResult> {
        self.Runtime
            .Tools
            .InvokePrepared(self.Context, Prepared.Call, Prepared.Preview, self.Journal)
            .await
    }
    fn RequiresReconciliation(&self, Definition: &ToolSpec) -> bool {
        self.Journal
            .RequiresEffectReconciliation(&Definition.SideEffect)
    }
}

async fn Reject(
    Journal: &dyn ToolJournal,
    Call: &ToolCall,
    Error: Fault,
    Attributes: &ToolAttributes,
) -> Result<ToolResult> {
    let Result = FailureResult(Call, Error);
    Journal.RecordRejection(Call, &Result, Attributes).await?;
    Ok(Result)
}
