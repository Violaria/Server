//! Durable inference identity and admission. No provider request is made here.
use super::*;
use ArmillaryServerPorts::Gateway::{Amount::Amount, Invalid, Kinds, Ledger::*, Snapshot::*};
mod Accounting;
pub(crate) mod Billing;
mod Reestimate;
pub(super) use Accounting::{Candidates as PriceCandidates, ModelPrices};
pub(super) use Health::{Policy as CurrentInstancePolicy, State as InstanceHealth};
mod Candidates;
mod Execution;
mod Health;
mod OperationCleanup;
mod OperationContext;
mod OperationFrames;
mod OperationRecovery;
mod OperationRequest;
mod OperationTerminal;
mod Operations;
pub(crate) mod Quota;
pub(super) mod Recovery;
mod Retry;
mod Scopes;
pub(crate) mod Selection;
mod Selectors;
mod Settlement;

fn Bounded<T: serde::Serialize>(Value: &T, Maximum: usize) -> Result<String> {
    let Body = Encode(Value)?;
    if Body.len() > Maximum {
        return Err(Invalid("Gateway record exceeds its byte limit"));
    }
    Ok(Body)
}
async fn CallTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<CallRecord> {
    let Body: Option<String> = sqlx::query_scalar("SELECT Body FROM GatewayCalls WHERE Id=?")
        .bind(Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
    Decode(&Body.ok_or_else(|| Fault::New("Gateway.CallMissing", "Call intent does not exist"))?)
}
async fn AttemptTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<GatewayAttempt> {
    let Body: Option<String> = sqlx::query_scalar("SELECT Body FROM GatewayAttempts WHERE Id=?")
        .bind(Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
    Decode(
        &Body.ok_or_else(|| {
            Fault::New("Gateway.AttemptMissing", "Dispatch attempt does not exist")
        })?,
    )
}
async fn SaveAttempt(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
) -> Result<()> {
    ValidateDocument("GatewayAttempt", &json!(Attempt)).map_err(Invalid)?;
    sqlx::query("UPDATE GatewayAttempts SET Body=?,State=? WHERE Id=?")
        .bind(Encode(Attempt)?)
        .bind(Wire(&Attempt.State)?)
        .bind(&Attempt.AttemptId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
fn ValidateDecision(Call: &CallRecord, Decision: &GatewayRouteDecision) -> Result<()> {
    ValidateDocument("GatewayRouteDecision", &json!(Decision)).map_err(Invalid)?;
    if Decision.CallId != Call.Spec.Intent.CallId
        || Decision.SelectionId != Call.Spec.SelectionId
        || Decision.Consumer != Call.Spec.Intent.Consumer
        || Decision.SelectionOrdinal != Call.Ordinal
        || Decision.DecidedAtUnixMs < Call.Spec.Intent.CreatedAtUnixMs
    {
        return Err(Invalid(
            "Decision identity, ordinal or time disagrees with accepted call",
        ));
    }
    let Selected: Vec<_> = Decision
        .Candidates
        .iter()
        .filter(|Value| Value.State == GatewayCandidateState::Selected)
        .collect();
    if Selected.len() != 1 {
        return Err(Invalid("Decision must select exactly one candidate"));
    }
    if let Some(Snapshot) = &Call.Spec.Route {
        if Decision.Route != Some(Version(&Snapshot.Route.Id, Snapshot.Route.Revision))
            || Decision.Policy != Some(Version(&Snapshot.Policy.Id, Snapshot.Policy.Revision))
        {
            return Err(Invalid("Decision changed the frozen route or policy"));
        }
        let Expected: std::collections::BTreeSet<_> = Snapshot
            .Route
            .Candidates
            .iter()
            .map(|Candidate| Candidate.Id.as_str())
            .collect();
        let Actual: std::collections::BTreeSet<_> = Decision
            .Candidates
            .iter()
            .map(|Candidate| Candidate.CandidateId.as_str())
            .collect();
        if Actual != Expected || Actual.len() != Decision.Candidates.len() {
            return Err(Invalid("Decision candidate evidence is incomplete"));
        }
        let Target = Snapshot
            .Targets
            .iter()
            .find(|Target| TargetId(Target) == Selected[0].CandidateId)
            .ok_or_else(|| Invalid("Selected target is outside the frozen pool"))?;
        let Policy = InstancePolicy(Target);
        if TargetIdentity(Target) != Decision.Target
            || Decision.InstancePolicy != Some(Version(&Policy.Id, Policy.Revision))
        {
            return Err(Invalid("Decision substituted the frozen target"));
        }
    } else if Call.Spec.FixedTarget.as_ref() != Some(&Decision.Target)
        || Decision.Route.is_some()
        || Decision.Policy.is_some()
        || Decision.Candidates.len() != 1
    {
        return Err(Invalid("Fixed-target call cannot acquire a route pool"));
    }
    Ok(())
}
/// The budget reservation an attempt was admitted under. Admission links at
/// most one of the account, workflow and selector budgets.
fn AdmittedReservation(Attempt: &GatewayAttempt) -> Option<ExecutionReservation> {
    Attempt
        .ExecutionBudget
        .clone()
        .map(ExecutionReservation::Account)
        .or_else(|| {
            Attempt
                .WorkflowBudget
                .clone()
                .map(ExecutionReservation::Workflow)
        })
        .or_else(|| {
            Attempt
                .SelectorBudget
                .as_ref()
                .map(|Budget| ExecutionReservation::Selector {
                    Id: Budget.ReservationId.clone(),
                    CandidateAttempt: Budget.CandidateAttemptId.clone(),
                    ResultDigest: Budget.ResultDigest.clone(),
                })
        })
}
async fn CurrentTarget(
    Transaction: &mut Transaction<'_, Sqlite>,
    Decision: &GatewayRouteDecision,
) -> Result<()> {
    let PolicyId: Option<String> =
        sqlx::query_scalar("SELECT ConfigId FROM GatewayInstances WHERE InstanceId=?")
            .bind(&Decision.Target.Instance.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    if PolicyId.as_deref()
        != Decision
            .InstancePolicy
            .as_ref()
            .map(|Policy| Policy.Id.as_str())
    {
        return Err(Invalid(
            "Decision must retain the instance's published policy",
        ));
    }
    if let Some(Route) = &Decision.Route {
        let GatewayConfiguration::Routes(Current) =
            Gateway::Latest(Transaction, Kinds::Routes, &Route.Id).await?
        else {
            return Err(Invalid("Expected route"));
        };
        if !Current.Value.Enabled {
            return Err(Fault::New(
                "Gateway.RouteDisabled",
                "Route is currently disabled",
            ));
        }
    }
    if let Some(Policy) = &Decision.InstancePolicy {
        let GatewayConfiguration::InstancePolicies(Current) =
            Gateway::Latest(Transaction, Kinds::InstancePolicies, &Policy.Id).await?
        else {
            return Err(Invalid("Expected instance policy"));
        };
        // A policy belongs to an instance ID and serves every revision of it.
        if !Current.Value.Enabled || Current.Value.Instance.Id != Decision.Target.Instance.Id {
            return Err(Fault::New(
                "Gateway.InstanceDisabled",
                "Instance policy is disabled or changed ownership",
            ));
        }
    }
    let Instance: BackendInstance = serde_json::from_value(
        Gateway::Existing(Transaction, "Instances", &Decision.Target.Instance).await?,
    )
    .map_err(Database)?;
    // A capability binding calls the implementation its instance driver uses
    // for the capability; a model binding and a probe use the instance driver.
    let Driver = match &Decision.Target.Target {
        GatewayTargetVersion::Instance(_) => Instance.Driver.clone(),
        Target => {
            let (Kind, Reference) = ArmillaryServerPorts::Gateway::TargetVersion(Target);
            let Body = Gateway::Existing(Transaction, Kind, Reference).await?;
            ArmillaryServerPorts::Configuration::BindingInstance(
                Instance.clone(),
                Body["Capability"]["Id"].as_str(),
            )
            .Driver
        }
    };
    if Driver != Decision.Target.Driver {
        return Err(Invalid("Decision driver differs from binding"));
    }
    if let GatewayTargetVersion::Instance(Target) = &Decision.Target.Target {
        if Target.Reference != Decision.Target.Instance
            || Decision.Target.Model.is_some()
            || Decision.Target.Profile.is_some()
            || Decision.Target.EmbeddingFingerprint.is_some()
        {
            return Err(Invalid(
                "Instance probe target must not claim a model binding",
            ));
        }
        return Ok(());
    }
    let (Kind, Reference) = ArmillaryServerPorts::Gateway::TargetVersion(&Decision.Target.Target);
    let Binding = Gateway::Existing(Transaction, Kind, Reference).await?;
    // A model binding names its provider's model; a capability binding its own.
    let Model = match &Decision.Target.Target {
        GatewayTargetVersion::Model(_) => "ProviderModel",
        _ => "Model",
    };
    // A binding names its instance by ID; the decision also names the revision it ran on.
    if Binding["Instance"]["Id"] != Decision.Target.Instance.Id.as_str()
        || Binding.get(Model)
            != Decision
                .Target
                .Model
                .as_ref()
                .map(|Value| json!(Value))
                .as_ref()
    {
        return Err(Invalid("Selected model or instance differs from binding"));
    }
    Ok(())
}

#[async_trait]
impl GatewayLedger for Store {
    async fn GatewayPrincipalRate(&self, Call: &str) -> Result<Option<(String, GatewayRateLimit)>> {
        let Row: Option<(String,String)> = sqlx::query_as(
            "SELECT P.Id,P.Access FROM GatewayCalls C JOIN Principals P ON P.Id=C.AccountingPrincipal WHERE C.Id=?"
        ).bind(Call).fetch_optional(&self.Pool).await.map_err(Database)?;
        let Some((Id, Body)) = Row else {
            return Ok(None);
        };
        let Access: PrincipalAccess = Decode(&Body)?;
        Ok(Access.Rate.map(|Rate| (Id, Rate)))
    }

    async fn CheckpointGatewayInitial(
        &self,
        Id: &str,
        Initial: &ArmillaryServerPorts::Gateway::Operations::RemoteInitialResponse,
        Timestamp: u64,
    ) -> Result<()> {
        OperationFrames::Initial(self, Id, Initial, Timestamp).await
    }
    async fn GatewayInitialResponse(
        &self,
        Id: &str,
        Operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        OperationFrames::LoadInitial(self, Id, Operation).await
    }

    fn SupportsRemoteStream(&self) -> bool {
        true
    }
    async fn CheckpointGatewayFrame(
        &self,
        Id: &str,
        Frame: &ArmillaryServerPorts::Gateway::Operations::RemoteStreamFrame,
        Timestamp: u64,
    ) -> Result<()> {
        OperationFrames::Checkpoint(self, Id, Frame, Timestamp).await
    }
    async fn GatewayOperationFrames(
        &self,
        Id: &str,
        Operation: &ModelOperationResult,
    ) -> Result<Vec<NativeStreamEvent>> {
        OperationFrames::Load(self, Id, Operation).await
    }

    async fn AuthorizeGatewayCleanup(
        &self,
        Id: &str,
        Timestamp: u64,
    ) -> Result<Option<ArmillaryServerPorts::Gateway::Operations::RemoteOperation>> {
        OperationCleanup::Authorize(self, Id, Timestamp).await
    }

    async fn BindGatewayOperationRequest(
        &self,
        Id: &str,
        Request: &ArmillaryServerPorts::Gateway::Operations::RemoteModelRequest,
    ) -> Result<()> {
        OperationRequest::Bind(self, Id, Request).await
    }
    async fn GatewayOperationRequest(
        &self,
        Id: &str,
    ) -> Result<ArmillaryServerPorts::Gateway::Operations::RemoteModelRequest> {
        OperationRequest::Load(self, Id).await
    }

    async fn AuthorizeGatewayOperation(
        &self,
        Id: &str,
        Authority: &DispatchAuthority,
    ) -> Result<ArmillaryServerPorts::Gateway::Operations::RemoteOperationAccess> {
        OperationContext::Authorize(self, Id, Authority).await
    }

    async fn TerminateGatewayOperation(
        &self,
        Id: &str,
        Receipt: &ArmillaryServerPorts::Gateway::Operations::RemoteTermination,
        Timestamp: u64,
    ) -> Result<()> {
        OperationTerminal::Terminate(self, Id, Receipt, Timestamp).await
    }

    async fn CancelGatewayOperation(&self, Id: &str, Reason: &str, Timestamp: u64) -> Result<()> {
        Operations::Cancel(self, Id, Reason, Timestamp).await
    }
    async fn CheckpointGatewayOperation(
        &self,
        Id: &str,
        Operation: &ModelOperationResult,
        Timestamp: u64,
    ) -> Result<()> {
        Operations::Checkpoint(self, Id, Operation, Timestamp).await
    }
    async fn GatewayOperation(
        &self,
        Id: &str,
    ) -> Result<Option<ArmillaryServerPorts::Gateway::Operations::RemoteOperation>> {
        Operations::Load(self, Id).await
    }
    async fn ObserveGatewayUsage(&self, Id: &str, Usage: &GatewayUsage) -> Result<()> {
        Accounting::Observe(self, Id, Usage).await
    }
    async fn GatewayHealth(
        &self,
        Instance: &VersionRef,
        Timestamp: u64,
    ) -> Result<ArmillaryServerPorts::Gateway::Health::HealthView> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Health::View(&mut Transaction, Instance, Timestamp).await
    }
    async fn FailGatewayAttempt(
        &self,
        Id: &str,
        Fact: &ArmillaryServerPorts::Gateway::Health::FailureRecord,
    ) -> Result<GatewayAttempt> {
        Health::Failure(self, Id, Fact).await
    }
    async fn LatestGatewayAttempt(&self, Call: &str) -> Result<Option<GatewayAttempt>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Retry::Latest(&mut Transaction, Call).await
    }
    async fn AcceptGatewayCall(&self, Spec: &CallSpec) -> Result<CallRecord> {
        ValidateDocument("GatewayCallIntent", &json!(Spec.Intent)).map_err(Invalid)?;
        if Spec
            .FixedTarget
            .as_ref()
            .is_some_and(|Target| matches!(Target.Target, GatewayTargetVersion::Instance(_)))
            && (Spec.Intent.Purpose != GatewayPurpose::Probe
                || !matches!(Spec.Intent.Owner, GatewayCallOwner::Host(_)))
        {
            return Err(Invalid("Instance targets are restricted to Host probes"));
        }

        match (&Spec.Route, &Spec.FixedTarget) {
            (Some(Route), None) => ValidateSnapshot(Route)?,
            (None, Some(Target)) => {
                ValidateDocument("GatewayTargetIdentity", &json!(Target)).map_err(Invalid)?
            }
            _ => {
                return Err(Invalid(
                    "Call requires one frozen route or one fixed target",
                ));
            }
        }
        if Spec.SelectionId.is_some() && Spec.Route.is_none() {
            return Err(Invalid("A selected call requires its frozen route"));
        }
        let Request = Bounded(Spec, crate::Limits::GatewayRecordBytes)?;
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        if let Some(Row) = sqlx::query("SELECT Request,Body FROM GatewayCalls WHERE Id=?")
            .bind(&Spec.Intent.CallId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
        {
            if Row.get::<String, _>("Request") != Request {
                return Err(Fault::New(
                    "Gateway.CallConflict",
                    "Call ID has different accepted content",
                ));
            }
            return Decode(Row.get("Body"));
        }
        Execution::AuthorizeCall(&mut Transaction, Spec).await?;
        let Ordinal = if let Some(Snapshot) = &Spec.Route {
            ValidatePublishedRoute(&mut Transaction, Snapshot).await?;
            if let Some(Id) = &Spec.SelectionId {
                let Selected = Selection::Load(&mut Transaction, Id).await?;
                if Selected.Intent.Owner != Spec.Intent.Owner
                    || Selected.Intent.Route != *Snapshot
                    || Selected.Choice.is_none()
                {
                    return Err(Invalid("Call does not own its frozen model selection"));
                }
                Selected.Ordinal
            } else {
                AllocateRouteOrdinal(&mut Transaction, Snapshot).await?
            }
        } else {
            0
        };
        let Record = CallRecord {
            Spec: Spec.clone(),
            Ordinal,
            WorkspaceId: Execution::Workspace(&mut Transaction, &Spec.Intent).await?,
        };
        sqlx::query(
            "INSERT INTO GatewayCalls(Id,Request,Body,Consumer,CreatedMs) VALUES(?,?,?,?,?)",
        )
        .bind(&Spec.Intent.CallId)
        .bind(Request)
        .bind(Encode(&Record)?)
        .bind(&Spec.Intent.Consumer)
        .bind(Spec.Intent.CreatedAtUnixMs as i64)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Record)
    }
    async fn GatewayCall(&self, Id: &str) -> Result<CallRecord> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        CallTransaction(&mut Transaction, Id).await
    }
    async fn GatewayQuotaRequirements(
        &self,
        Decision: &GatewayRouteDecision,
    ) -> Result<Vec<GatewayQuotaGroup>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Call = CallTransaction(&mut Transaction, &Decision.CallId).await?;
        ValidateDecision(&Call, Decision)?;
        Selection::ValidateChoice(&mut Transaction, &Call, Decision).await?;
        Scopes::Required(&mut Transaction, &Call, Decision).await
    }
    async fn PrepareGatewayAttempt(&self, Admission: &Admission) -> Result<GatewayAttempt> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Decision = &Admission.Decision;
        let mut RequestValue = json!({"Decision":Decision,"Estimates":Admission.Estimates,"Execution":Execution::Request(&Admission.Execution)});
        if let Some(Digest) = &Admission.EffectiveRequestDigest {
            RequestValue["EffectiveRequestDigest"] = json!(Digest);
        }
        if let Some(Bound) = &Admission.Bound
            && (Bound.RequestedTier.is_some() || Bound.Batch)
        {
            RequestValue["Pricing"] =
                json!({"RequestedTier":Bound.RequestedTier,"Batch":Bound.Batch});
        }
        let Request = Bounded(&RequestValue, crate::Limits::GatewayAttemptRequestBytes)?;
        if let Some(Row) = sqlx::query("SELECT Admission,Body FROM GatewayAttempts WHERE Id=?")
            .bind(&Decision.AttemptId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
        {
            if Row.get::<String, _>("Admission") != Request {
                return Err(Fault::New(
                    "Gateway.AttemptConflict",
                    "Attempt ID has different admission content",
                ));
            }
            return Decode(Row.get("Body"));
        }
        let Call = CallTransaction(&mut Transaction, &Decision.CallId).await?;
        ValidateDecision(&Call, Decision)?;
        Selection::ValidateChoice(&mut Transaction, &Call, Decision).await?;
        Execution::AuthorizeCall(&mut Transaction, &Call.Spec).await?;
        Execution::CheckWorkspace(&mut Transaction, &Call).await?;
        CurrentTarget(&mut Transaction, Decision).await?;
        let Number = Retry::Admit(&mut Transaction, &Call, Decision).await?;
        let (ExecutionBudget, WorkflowBudget, SelectorBudget) = Execution::Reserve(
            self,
            &mut Transaction,
            &Call,
            &Admission.Execution,
            Decision,
        )
        .await?;
        let mut Attempt = GatewayAttempt {
            AttemptId: Decision.AttemptId.clone(),
            CallId: Decision.CallId.clone(),
            Number,
            State: GatewayAttemptState::Prepared,
            DispatchEvidence: GatewayDispatchEvidence::NotSent,
            Decision: Decision.clone(),
            Reservations: Vec::new(),
            ExecutionBudget,
            WorkflowBudget,
            SelectorBudget,
            EffectiveRequestDigest: Admission.EffectiveRequestDigest.clone(),
            CreatedAtUnixMs: Decision.DecidedAtUnixMs,
            DispatchedAtUnixMs: None,
            StreamStartedAtUnixMs: None,
            RemoteCapabilityId: None,
            SettledAtUnixMs: None,
            Usage: None,
            Costs: None,
            PriceSnapshot: None,
            PricePlan: None,
            ErrorCode: None,
            ResultDigest: None,
        };
        let (Prices, Plan) =
            Accounting::Prices(&mut Transaction, &Attempt, Admission.Bound.as_ref()).await?;
        Attempt.PriceSnapshot = Some(Prices);
        Attempt.PricePlan = Plan;
        Health::Admit(
            &mut Transaction,
            &Call,
            &Attempt,
            Decision.DecidedAtUnixMs,
            false,
        )
        .await?;
        sqlx::query("INSERT INTO GatewayAttempts(Id,CallId,Number,State,InstanceId,Consumer,CreatedMs,Admission,Body,BudgetAccount,BudgetSample,WorkflowJob,WorkflowStep,WorkflowSample) VALUES(?,?,?,'Prepared',?,?,?,?,?,?,?,?,?,?)")
            .bind(&Decision.AttemptId).bind(&Decision.CallId).bind(Number as i64).bind(&Decision.Target.Instance.Id).bind(&Decision.Consumer).bind(Decision.DecidedAtUnixMs as i64).bind(Request).bind(Encode(&Attempt)?)
            .bind(Attempt.ExecutionBudget.as_ref().map(|Value|&Value.AccountId)).bind(Attempt.ExecutionBudget.as_ref().map(|Value|&Value.ReservationId))
            .bind(Attempt.WorkflowBudget.as_ref().map(|Value|&Value.JobId)).bind(Attempt.WorkflowBudget.as_ref().map(|Value|&Value.StepId)).bind(Attempt.WorkflowBudget.as_ref().map(|Value|&Value.ReservationId))
            .execute(&mut **Transaction).await.map_err(Database)?;
        OperationContext::Prepare(&mut Transaction, &Call, &Attempt).await?;
        Attempt.Reservations = Quota::Reserve(
            &mut Transaction,
            &Call,
            &Attempt,
            &Admission.Estimates,
            Admission.Bound.as_ref(),
        )
        .await?;
        SaveAttempt(&mut Transaction, &Attempt).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Attempt)
    }
    async fn DispatchGatewayAttempt(&self, Id: &str, Timestamp: u64) -> Result<bool> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let mut Attempt = AttemptTransaction(&mut Transaction, Id).await?;
        if Attempt.State != GatewayAttemptState::Prepared {
            return Ok(false);
        }
        if Timestamp < Attempt.CreatedAtUnixMs
            || Timestamp > ArmillaryServerPorts::Limits::ExactInteger
        {
            return Err(Invalid("Invalid dispatch timestamp"));
        }
        let Call = CallTransaction(&mut Transaction, &Attempt.CallId).await?;
        Execution::AuthorizeCall(&mut Transaction, &Call.Spec).await?;
        Execution::CheckWorkspace(&mut Transaction, &Call).await?;
        CurrentTarget(&mut Transaction, &Attempt.Decision).await?;
        let Budget = AdmittedReservation(&Attempt);
        Execution::Reserve(self, &mut Transaction, &Call, &Budget, &Attempt.Decision).await?;
        OperationContext::Check(&mut Transaction, &Call, &Attempt).await?;
        Quota::Recheck(&mut Transaction, &Call, &Attempt, Timestamp).await?;
        Health::Admit(&mut Transaction, &Call, &Attempt, Timestamp, true).await?;
        Attempt.State = GatewayAttemptState::Dispatched;
        Attempt.DispatchEvidence = GatewayDispatchEvidence::MayHaveExecuted;
        Attempt.DispatchedAtUnixMs = Some(Timestamp);
        SaveAttempt(&mut Transaction, &Attempt).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(true)
    }
    async fn CheckpointCapability(&self, Id: &str, RemoteId: &str) -> Result<()> {
        if RemoteId.is_empty() || RemoteId.len() > 256 || RemoteId.chars().any(char::is_control) {
            return Err(Invalid("Invalid remote capability task ID"));
        }
        let mut Tx = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let mut Attempt = AttemptTransaction(&mut Tx, Id).await?;
        let Call = CallTransaction(&mut Tx, &Attempt.CallId).await?;
        if Call.Spec.Intent.Purpose != GatewayPurpose::Capability
            || Attempt.State != GatewayAttemptState::Dispatched
            || Attempt
                .RemoteCapabilityId
                .as_deref()
                .is_some_and(|Prior| Prior != RemoteId)
        {
            return Err(Invalid("Remote receipt conflicts with its attempt"));
        }
        Attempt.RemoteCapabilityId = Some(RemoteId.to_owned());
        SaveAttempt(&mut Tx, &Attempt).await?;
        Tx.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn CheckCapabilityRetrieval(&self, Id: &str) -> Result<()> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let Attempt = AttemptTransaction(&mut Tx, Id).await?;
        let Call = CallTransaction(&mut Tx, &Attempt.CallId).await?;
        if Call.Spec.Intent.Purpose != GatewayPurpose::Capability
            || Attempt.RemoteCapabilityId.is_none()
            || !matches!(
                Attempt.State,
                GatewayAttemptState::Dispatched | GatewayAttemptState::Uncertain
            )
        {
            return Err(Invalid(
                "Attempt does not have a retrievable capability task",
            ));
        }
        Execution::AuthorizeCall(&mut Tx, &Call.Spec).await?;
        Execution::CheckWorkspace(&mut Tx, &Call).await?;
        CurrentTarget(&mut Tx, &Attempt.Decision).await
    }
    async fn CheckGatewayDispatch(&self, Id: &str) -> Result<()> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
        if Attempt.State != GatewayAttemptState::Dispatched {
            return Err(Fault::New(
                "Gateway.State",
                "Dispatch grant is no longer ready",
            ));
        }
        let Call = CallTransaction(&mut Transaction, &Attempt.CallId).await?;
        Execution::AuthorizeCall(&mut Transaction, &Call.Spec).await?;
        Execution::CheckWorkspace(&mut Transaction, &Call).await?;
        OperationContext::Check(&mut Transaction, &Call, &Attempt).await?;
        let Budget = AdmittedReservation(&Attempt);
        Execution::Reserve(self, &mut Transaction, &Call, &Budget, &Attempt.Decision).await?;
        CurrentTarget(&mut Transaction, &Attempt.Decision).await?;
        Health::Admit(
            &mut Transaction,
            &Call,
            &Attempt,
            crate::MemoryFederation::NowMs(),
            false,
        )
        .await?;
        Ok(())
    }
    async fn CancelPreparedGatewayAttempt(
        &self,
        Id: &str,
        Code: &str,
        Timestamp: u64,
    ) -> Result<bool> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
        if Attempt.State != GatewayAttemptState::Prepared {
            return Ok(false);
        }
        Settlement::SettleTransaction(
            &mut Transaction,
            &GatewaySettlement {
                OperationId: format!("unsent:{}", Digest(Id.as_bytes())),
                AttemptId: Id.into(),
                State: "Cancelled".into(),
                DispatchEvidence: GatewayDispatchEvidence::NotSent,
                Usage: GatewayUsage {
                    ReportedTier: None,
                    Quantities: vec![],
                    Raw: None,
                },
                Costs: vec![],
                ResultDigest: None,
                ErrorCode: Some(Code.into()),
                SettledAtUnixMs: Timestamp,
            },
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(true)
    }
    async fn StreamGatewayAttempt(&self, Id: &str, Timestamp: u64) -> Result<()> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let mut Attempt = AttemptTransaction(&mut Transaction, Id).await?;
        if !matches!(
            Attempt.State,
            GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
        ) || Attempt
            .DispatchedAtUnixMs
            .is_none_or(|Sent| Timestamp < Sent)
            || Timestamp > ArmillaryServerPorts::Limits::ExactInteger
        {
            return Err(Fault::New(
                "Gateway.State",
                "Attempt cannot enter streaming",
            ));
        }
        if Attempt.StreamStartedAtUnixMs.is_none() {
            Attempt.StreamStartedAtUnixMs = Some(Timestamp);
        }
        Attempt.State = GatewayAttemptState::Streaming;
        SaveAttempt(&mut Transaction, &Attempt).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn AcceptGatewayOperation(
        &self,
        Response: &AcceptedResponse,
        Authority: &DispatchAuthority,
    ) -> Result<()> {
        Settlement::AcceptChecked(self, Response, Some(Authority)).await
    }
    async fn AcceptGatewayResponse(&self, Response: &AcceptedResponse) -> Result<()> {
        Settlement::Accept(self, Response).await
    }
    async fn GatewayResponse(&self, Id: &str) -> Result<Option<AcceptedResponse>> {
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
                .bind(Id)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        Body.as_deref().map(Decode).transpose()
    }
    async fn SettleGatewayAttempt(&self, Value: &GatewaySettlement) -> Result<GatewayAttempt> {
        Settlement::Settle(self, Value).await
    }
    async fn GatewayAttempt(&self, Id: &str) -> Result<GatewayAttempt> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        AttemptTransaction(&mut Transaction, Id).await
    }
    async fn GatewayUsage(&self, Query: &GatewayUsageQuery) -> Result<GatewayUsagePage> {
        Recovery::Usage(self, Query).await
    }
    async fn RecoverGatewayAttempts(&self, Timestamp: u64) -> Result<u64> {
        Recovery::Recover(self, Timestamp).await
    }
}

pub(crate) async fn ConfirmedAccount(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: &str,
    Sample: &str,
    Output: &ArmillaryServerPorts::ModelOutput,
) -> Result<()> {
    let Id: Option<String> = sqlx::query_scalar(
        "SELECT Id FROM GatewayAttempts WHERE BudgetAccount=? AND BudgetSample=?",
    )
    .bind(Account)
    .bind(Sample)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    if let Some(Id) = Id {
        Settlement::ConfirmModel(Transaction, &Id, Output).await?;
    }
    Ok(())
}
pub(crate) async fn ConfirmedWorkflow(
    Transaction: &mut Transaction<'_, Sqlite>,
    Job: &str,
    Path: &str,
    Sample: &str,
    Output: &ArmillaryServerPorts::ModelOutput,
) -> Result<()> {
    let Id:Option<String>=sqlx::query_scalar("SELECT Id FROM GatewayAttempts WHERE WorkflowJob=? AND WorkflowStep=? AND WorkflowSample=?").bind(Job).bind(Path).bind(Sample).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    if let Some(Id) = Id {
        Settlement::ConfirmModel(Transaction, &Id, Output).await?;
    }
    Ok(())
}

impl Store {
    /// Gives up the stored result of a settled attempt that nothing reads again;
    /// its accounting stays.
    pub async fn DiscardGatewayResult(&self, AttemptId: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query(
            "UPDATE GatewayResponses SET Body=json_set(Body,'$.Payload',json('{}')) WHERE AttemptId=?",
        )
        .bind(AttemptId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Recheck the caller's actual lease/epoch before exposing an accepted result.
    pub async fn AuthorizeGatewayOwner(&self, Authority: &DispatchAuthority) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        AuthorizeDispatch(&mut Transaction, Authority).await
    }
}

async fn ValidatePublishedRoute(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &GatewayRouteSnapshot,
) -> Result<()> {
    let Route = &Snapshot.Route;
    let GatewayConfiguration::Routes(Published) = Gateway::Config(
        Transaction,
        Kinds::Routes,
        &Version(&Route.Id, Route.Revision),
    )
    .await?
    else {
        return Err(Invalid("Expected route"));
    };
    if &Published.Value != Route {
        return Err(Invalid("Frozen route is not its published revision"));
    }
    let GatewayConfiguration::Policies(Policy) = Gateway::Config(
        Transaction,
        Kinds::Policies,
        &Version(&Snapshot.Policy.Id, Snapshot.Policy.Revision),
    )
    .await?
    else {
        return Err(Invalid("Expected route policy"));
    };
    if Policy.Value != Snapshot.Policy {
        return Err(Invalid("Frozen policy is not its published revision"));
    }
    for Target in &Snapshot.Targets {
        let Identity = TargetIdentity(Target);
        let Policy = InstancePolicy(Target);
        let GatewayConfiguration::InstancePolicies(Saved) = Gateway::Config(
            Transaction,
            Kinds::InstancePolicies,
            &Version(&Policy.Id, Policy.Revision),
        )
        .await?
        else {
            return Err(Invalid("Expected instance policy"));
        };
        if &Saved.Value != Policy {
            return Err(Invalid("Frozen instance policy was changed"));
        }
        let (Kind, Reference) = ArmillaryServerPorts::Gateway::TargetVersion(&Identity.Target);
        // Stored configurations compare in their typed form: a number keeps
        // its value, not the spelling it was published with.
        let Stored = |Value: Value| Value.to_string();
        let Changed = match Target {
            GatewayFrozenTarget::Model(Target) => {
                ArmillaryServerPorts::Configuration::BindingInstance(
                    Decode::<BackendInstance>(&Stored(
                        Gateway::Existing(Transaction, "Instances", &Identity.Instance).await?,
                    ))?,
                    None,
                ) != Target.Model.Instance
                    || Decode::<ModelBinding>(&Stored(
                        Gateway::Existing(Transaction, Kind, Reference).await?,
                    ))? != Target.Model.Binding
            }
            GatewayFrozenTarget::Capability(Target) => {
                let Capability = &Target.Capability.Capability;
                if Gateway::Existing(
                    Transaction,
                    "Capabilities",
                    &Version(&Capability.Id, Capability.Revision),
                )
                .await?
                    != json!(Capability)
                {
                    return Err(Invalid("Frozen capability was changed"));
                }
                ArmillaryServerPorts::Configuration::BindingInstance(
                    Decode::<BackendInstance>(&Stored(
                        Gateway::Existing(Transaction, "Instances", &Identity.Instance).await?,
                    ))?,
                    Some(&Target.Capability.Binding.Capability.Id),
                ) != Target.Capability.Instance
                    || Decode::<CapabilityBinding>(&Stored(
                        Gateway::Existing(Transaction, Kind, Reference).await?,
                    ))? != Target.Capability.Binding
            }
        };
        if Changed {
            return Err(Invalid("Frozen backend or binding was changed"));
        }
    }

    Ok(())
}

impl Store {
    /// The next selection ordinal of a frozen Route, for strategies that
    /// rotate between candidates.
    pub async fn NextRouteOrdinal(&self, Snapshot: &GatewayRouteSnapshot) -> Result<u64> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Ordinal = AllocateRouteOrdinal(&mut Transaction, Snapshot).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(Ordinal)
    }
}

async fn AllocateRouteOrdinal(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &GatewayRouteSnapshot,
) -> Result<u64> {
    let Route = &Snapshot.Route;
    let Key = format!("{}@{}", Route.Id, Route.Revision);
    sqlx::query("INSERT OR IGNORE INTO GatewayRouteCounters(RouteKey,NextOrdinal) VALUES(?,0)")
        .bind(&Key)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    let Ordinal: i64 =
        sqlx::query_scalar("SELECT NextOrdinal FROM GatewayRouteCounters WHERE RouteKey=?")
            .bind(&Key)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if Ordinal >= ArmillaryServerPorts::Limits::ExactInteger as i64 {
        return Err(Invalid("Route ordinal exhausted"));
    }
    sqlx::query("UPDATE GatewayRouteCounters SET NextOrdinal=NextOrdinal+1 WHERE RouteKey=?")
        .bind(Key)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(Ordinal as u64)
}

/// Shared trusted execution guard, also used by independent network tools.
pub(crate) async fn AuthorizeDispatch(
    Transaction: &mut Transaction<'_, Sqlite>,
    Authority: &DispatchAuthority,
) -> Result<()> {
    Execution::Authorize(
        Transaction,
        &GatewayCallIntent {
            CallId: "authorization".into(),
            Owner: Authority.Owner.clone(),
            ExecutionFence: Authority.Fence.clone(),
            Consumer: "authorization".into(),
            Purpose: GatewayPurpose::Capability,
            RequestDigest: "0".repeat(64),
            CreatedAtUnixMs: 0,
        },
        None,
    )
    .await
}

/// Keep a cancelled/expired remote result from entering a journal after acceptance.
pub(crate) async fn GuardRemoteCommit(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<()> {
    let Row = sqlx::query("SELECT json_extract(o.Body,'$.CancelReason') AS Reason,c.DeadlineMs FROM GatewayRemoteOperations o LEFT JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId WHERE o.AttemptId=?")
        .bind(Id).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    if let Some(Row) = Row {
        if Row.get::<Option<String>, _>("Reason").is_some() {
            return Err(Fault::Cancelled());
        }
        let Deadline = Row
            .get::<Option<i64>, _>("DeadlineMs")
            .ok_or_else(|| Invalid("Remote result has no original deadline"))?;
        if Deadline as u64 <= crate::MemoryFederation::NowMs() {
            return Err(Fault::New(
                "Budget.Timeout",
                "Original remote inference deadline expired",
            ));
        }
    }
    Ok(())
}
pub(crate) async fn GuardRemoteAccountCommit(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: &str,
    Sample: &str,
) -> Result<()> {
    let Id: Option<String> = sqlx::query_scalar("SELECT a.Id FROM GatewayAttempts a JOIN GatewayRemoteOperations o ON o.AttemptId=a.Id WHERE a.BudgetAccount=? AND a.BudgetSample=?")
        .bind(Account).bind(Sample).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    if let Some(Id) = Id {
        GuardRemoteCommit(Transaction, &Id).await?;
    }
    Ok(())
}

impl Store {
    /// Records the models a probe of `instance` listed.
    pub async fn RecordProbedModels(
        &self,
        Instance: &VersionRef,
        Models: Vec<String>,
        Details: Option<
            std::collections::BTreeMap<String, ArmillaryProtocol::GatewayDiscoveredModel>,
        >,
        Capabilities: Option<Value>,
        Timestamp: u64,
    ) -> Result<()> {
        Health::RecordModels(self, Instance, Models, Details, Capabilities, Timestamp).await
    }
}
