//! Durable inference identity and admission. No provider request is made here.
use super::*;
use ArmillaryCore::Gateway::{Amount::Amount, invalid, Kinds, Ledger::*, Snapshot::*};
mod Accounting;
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
mod Quota;
pub(super) mod Recovery;
mod Retry;
mod Scopes;
pub(crate) mod Selection;
mod Selectors;
mod Settlement;

fn bounded<T: serde::Serialize>(value: &T, maximum: usize) -> Result<String> {
    let body = encode(value)?;
    if body.len() > maximum {
        return Err(invalid("Gateway record exceeds its byte limit"));
    }
    Ok(body)
}
async fn callTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
) -> Result<CallRecord> {
    let body: Option<String> = sqlx::query_scalar("SELECT Body FROM GatewayCalls WHERE Id=?")
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
    decode(&body.ok_or_else(|| Fault::new("gateway.callMissing", "Call intent does not exist"))?)
}
async fn attemptTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
) -> Result<GatewayAttempt> {
    let body: Option<String> = sqlx::query_scalar("SELECT Body FROM GatewayAttempts WHERE Id=?")
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
    decode(
        &body.ok_or_else(|| {
            Fault::new("gateway.attemptMissing", "Dispatch attempt does not exist")
        })?,
    )
}
async fn saveAttempt(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
) -> Result<()> {
    ValidateDocument("GatewayAttempt", &json!(attempt)).map_err(invalid)?;
    sqlx::query("UPDATE GatewayAttempts SET Body=?,State=? WHERE Id=?")
        .bind(encode(attempt)?)
        .bind(wire(&attempt.state)?)
        .bind(&attempt.attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
fn validateDecision(call: &CallRecord, decision: &GatewayRouteDecision) -> Result<()> {
    ValidateDocument("GatewayRouteDecision", &json!(decision)).map_err(invalid)?;
    if decision.callId != call.spec.intent.callId
        || decision.selectionId != call.spec.selectionId
        || decision.consumer != call.spec.intent.consumer
        || decision.selectionOrdinal != call.ordinal
        || decision.decidedAtUnixMs < call.spec.intent.createdAtUnixMs
    {
        return Err(invalid(
            "Decision identity, ordinal or time disagrees with accepted call",
        ));
    }
    let selected: Vec<_> = decision
        .candidates
        .iter()
        .filter(|value| value.state == GatewayCandidateState::Selected)
        .collect();
    if selected.len() != 1 {
        return Err(invalid("Decision must select exactly one candidate"));
    }
    if let Some(snapshot) = &call.spec.route {
        if decision.route != Some(version(&snapshot.route.id, snapshot.route.revision))
            || decision.policy != Some(version(&snapshot.policy.id, snapshot.policy.revision))
        {
            return Err(invalid("Decision changed the frozen route or policy"));
        }
        let expected: std::collections::BTreeSet<_> = snapshot
            .route
            .candidates
            .iter()
            .map(|candidate| candidate.id.as_str())
            .collect();
        let actual: std::collections::BTreeSet<_> = decision
            .candidates
            .iter()
            .map(|candidate| candidate.candidateId.as_str())
            .collect();
        if actual != expected || actual.len() != decision.candidates.len() {
            return Err(invalid("Decision candidate evidence is incomplete"));
        }
        let target = snapshot
            .targets
            .iter()
            .find(|target| targetId(target) == selected[0].candidateId)
            .ok_or_else(|| invalid("Selected target is outside the frozen pool"))?;
        let policy = instancePolicy(target);
        if targetIdentity(target) != decision.target
            || decision.instancePolicy != Some(version(&policy.id, policy.revision))
        {
            return Err(invalid("Decision substituted the frozen target"));
        }
    } else if call.spec.fixedTarget.as_ref() != Some(&decision.target)
        || decision.route.is_some()
        || decision.policy.is_some()
        || decision.candidates.len() != 1
    {
        return Err(invalid("Fixed-target call cannot acquire a route pool"));
    }
    Ok(())
}
/// The budget reservation an attempt was admitted under. Admission links at
/// most one of the account, workflow and selector budgets.
fn admittedReservation(attempt: &GatewayAttempt) -> Option<ExecutionReservation> {
    attempt
        .executionBudget
        .clone()
        .map(ExecutionReservation::Account)
        .or_else(|| {
            attempt
                .workflowBudget
                .clone()
                .map(ExecutionReservation::Workflow)
        })
        .or_else(|| {
            attempt
                .selectorBudget
                .as_ref()
                .map(|budget| ExecutionReservation::Selector {
                    id: budget.reservationId.clone(),
                    candidateAttempt: budget.candidateAttemptId.clone(),
                    resultDigest: budget.resultDigest.clone(),
                })
        })
}
async fn currentTarget(
    transaction: &mut Transaction<'_, Sqlite>,
    decision: &GatewayRouteDecision,
) -> Result<()> {
    let policyId: Option<String> = sqlx::query_scalar(
        "SELECT ConfigId FROM GatewayInstances WHERE InstanceId=? ORDER BY InstanceRevision DESC LIMIT 1",
    )
    .bind(&decision.target.instance.id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    if policyId.as_deref()
        != decision
            .instancePolicy
            .as_ref()
            .map(|policy| policy.id.as_str())
    {
        return Err(invalid(
            "Decision must retain the instance's published policy",
        ));
    }
    if let Some(route) = &decision.route {
        let GatewayConfiguration::Routes(current) =
            Gateway::latest(transaction, Kinds::ROUTES, &route.id).await?
        else {
            return Err(invalid("Expected route"));
        };
        if !current.value.enabled {
            return Err(Fault::new(
                "gateway.routeDisabled",
                "Route is currently disabled",
            ));
        }
    }
    if let Some(policy) = &decision.instancePolicy {
        let GatewayConfiguration::InstancePolicies(current) =
            Gateway::latest(transaction, Kinds::INSTANCE_POLICIES, &policy.id).await?
        else {
            return Err(invalid("Expected instance policy"));
        };
        // A policy belongs to an instance ID and serves every revision of it.
        if !current.value.enabled || current.value.instance.id != decision.target.instance.id {
            return Err(Fault::new(
                "gateway.instanceDisabled",
                "Instance policy is disabled or changed ownership",
            ));
        }
    }
    let instance: BackendInstance = serde_json::from_value(
        Gateway::existing(transaction, "instances", &decision.target.instance).await?,
    )
    .map_err(database)?;
    // A binding may name a driver of the instance's family; a probe uses the instance driver.
    let driver = match &decision.target.target {
        GatewayTargetRef::Instance(_) => None,
        target => {
            let (kind, reference) = ArmillaryCore::Gateway::targetReference(target);
            Gateway::existing(transaction, kind, reference).await?["driver"]
                .as_str()
                .map(str::to_owned)
        }
    };
    if *driver.as_ref().unwrap_or(&instance.driver) != decision.target.driver {
        return Err(invalid("Decision driver differs from binding"));
    }
    if let GatewayTargetRef::Instance(target) = &decision.target.target {
        if target.reference != decision.target.instance
            || decision.target.model.is_some()
            || decision.target.profile.is_some()
            || decision.target.embeddingFingerprint.is_some()
        {
            return Err(invalid(
                "Instance probe target must not claim a model binding",
            ));
        }
        return Ok(());
    }
    let (kind, reference) = ArmillaryCore::Gateway::targetReference(&decision.target.target);
    let binding = Gateway::existing(transaction, kind, reference).await?;
    // A model binding names its provider's model; a capability binding its own.
    let model = match &decision.target.target {
        GatewayTargetRef::Model(_) => "providerModel",
        _ => "model",
    };
    if binding["instance"] != json!(decision.target.instance)
        || binding.get(model)
            != decision
                .target
                .model
                .as_ref()
                .map(|value| json!(value))
                .as_ref()
    {
        return Err(invalid("Selected model or instance differs from binding"));
    }
    Ok(())
}

#[async_trait]
impl GatewayLedger for Store {
    async fn checkpointGatewayInitial(
        &self,
        id: &str,
        initial: &ArmillaryCore::Gateway::Operations::RemoteInitialResponse,
        timestamp: u64,
    ) -> Result<()> {
        OperationFrames::initial(self, id, initial, timestamp).await
    }
    async fn gatewayInitialResponse(
        &self,
        id: &str,
        operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        OperationFrames::loadInitial(self, id, operation).await
    }

    fn supportsRemoteStream(&self) -> bool {
        true
    }
    async fn checkpointGatewayFrame(
        &self,
        id: &str,
        frame: &ArmillaryCore::Gateway::Operations::RemoteStreamFrame,
        timestamp: u64,
    ) -> Result<()> {
        OperationFrames::checkpoint(self, id, frame, timestamp).await
    }
    async fn gatewayOperationFrames(
        &self,
        id: &str,
        operation: &ModelOperationResult,
    ) -> Result<Vec<NativeStreamEvent>> {
        OperationFrames::load(self, id, operation).await
    }

    async fn authorizeGatewayCleanup(
        &self,
        id: &str,
        timestamp: u64,
    ) -> Result<Option<ArmillaryCore::Gateway::Operations::RemoteOperation>> {
        OperationCleanup::authorize(self, id, timestamp).await
    }

    async fn bindGatewayOperationRequest(
        &self,
        id: &str,
        request: &ArmillaryCore::Gateway::Operations::RemoteModelRequest,
    ) -> Result<()> {
        OperationRequest::bind(self, id, request).await
    }
    async fn gatewayOperationRequest(
        &self,
        id: &str,
    ) -> Result<ArmillaryCore::Gateway::Operations::RemoteModelRequest> {
        OperationRequest::load(self, id).await
    }

    async fn authorizeGatewayOperation(
        &self,
        id: &str,
        authority: &DispatchAuthority,
    ) -> Result<ArmillaryCore::Gateway::Operations::RemoteOperationAccess> {
        OperationContext::authorize(self, id, authority).await
    }

    async fn terminateGatewayOperation(
        &self,
        id: &str,
        receipt: &ArmillaryCore::Gateway::Operations::RemoteTermination,
        timestamp: u64,
    ) -> Result<()> {
        OperationTerminal::terminate(self, id, receipt, timestamp).await
    }

    async fn cancelGatewayOperation(&self, id: &str, reason: &str, timestamp: u64) -> Result<()> {
        Operations::cancel(self, id, reason, timestamp).await
    }
    async fn checkpointGatewayOperation(
        &self,
        id: &str,
        operation: &ModelOperationResult,
        timestamp: u64,
    ) -> Result<()> {
        Operations::checkpoint(self, id, operation, timestamp).await
    }
    async fn gatewayOperation(
        &self,
        id: &str,
    ) -> Result<Option<ArmillaryCore::Gateway::Operations::RemoteOperation>> {
        Operations::load(self, id).await
    }
    async fn observeGatewayUsage(&self, id: &str, usage: &GatewayUsage) -> Result<()> {
        Accounting::observe(self, id, usage).await
    }
    async fn gatewayHealth(
        &self,
        instance: &VersionRef,
        timestamp: u64,
    ) -> Result<ArmillaryCore::Gateway::Health::HealthView> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        Health::view(&mut transaction, instance, timestamp).await
    }
    async fn failGatewayAttempt(
        &self,
        id: &str,
        fact: &ArmillaryCore::Gateway::Health::FailureRecord,
    ) -> Result<GatewayAttempt> {
        Health::failure(self, id, fact).await
    }
    async fn latestGatewayAttempt(&self, call: &str) -> Result<Option<GatewayAttempt>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        Retry::latest(&mut transaction, call).await
    }
    async fn acceptGatewayCall(&self, spec: &CallSpec) -> Result<CallRecord> {
        ValidateDocument("GatewayCallIntent", &json!(spec.intent)).map_err(invalid)?;
        if spec
            .fixedTarget
            .as_ref()
            .is_some_and(|target| matches!(target.target, GatewayTargetRef::Instance(_)))
            && (spec.intent.purpose != GatewayPurpose::Probe
                || !matches!(spec.intent.owner, GatewayCallOwner::Host(_)))
        {
            return Err(invalid("Instance targets are restricted to Host probes"));
        }

        match (&spec.route, &spec.fixedTarget) {
            (Some(route), None) => validateSnapshot(route)?,
            (None, Some(target)) => {
                ValidateDocument("GatewayTargetIdentity", &json!(target)).map_err(invalid)?
            }
            _ => {
                return Err(invalid(
                    "Call requires one frozen route or one fixed target",
                ));
            }
        }
        if spec.selectionId.is_some() && spec.route.is_none() {
            return Err(invalid("A selected call requires its frozen route"));
        }
        let request = bounded(spec, crate::Limits::GATEWAY_RECORD_BYTES)?;
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        if let Some(row) = sqlx::query("SELECT Request,Body FROM GatewayCalls WHERE Id=?")
            .bind(&spec.intent.callId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
        {
            if row.get::<String, _>("Request") != request {
                return Err(Fault::new(
                    "gateway.callConflict",
                    "Call ID has different accepted content",
                ));
            }
            return decode(row.get("Body"));
        }
        Execution::authorizeCall(&mut transaction, spec).await?;
        let ordinal = if let Some(snapshot) = &spec.route {
            validatePublishedRoute(&mut transaction, snapshot).await?;
            if let Some(id) = &spec.selectionId {
                let selected = Selection::load(&mut transaction, id).await?;
                if selected.intent.owner != spec.intent.owner
                    || selected.intent.route != *snapshot
                    || selected.choice.is_none()
                {
                    return Err(invalid("Call does not own its frozen model selection"));
                }
                selected.ordinal
            } else {
                allocateRouteOrdinal(&mut transaction, snapshot).await?
            }
        } else {
            0
        };
        let record = CallRecord {
            spec: spec.clone(),
            ordinal,
            workspaceId: Execution::workspace(&mut transaction, &spec.intent).await?,
        };
        sqlx::query(
            "INSERT INTO GatewayCalls(Id,Request,Body,Consumer,CreatedMs) VALUES(?,?,?,?,?)",
        )
        .bind(&spec.intent.callId)
        .bind(request)
        .bind(encode(&record)?)
        .bind(&spec.intent.consumer)
        .bind(spec.intent.createdAtUnixMs as i64)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(record)
    }
    async fn gatewayCall(&self, id: &str) -> Result<CallRecord> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        callTransaction(&mut transaction, id).await
    }
    async fn gatewayQuotaRequirements(
        &self,
        decision: &GatewayRouteDecision,
    ) -> Result<Vec<GatewayQuotaGroup>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let call = callTransaction(&mut transaction, &decision.callId).await?;
        validateDecision(&call, decision)?;
        Selection::validateChoice(&mut transaction, &call, decision).await?;
        Scopes::required(&mut transaction, &call, decision).await
    }
    async fn prepareGatewayAttempt(&self, admission: &Admission) -> Result<GatewayAttempt> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let decision = &admission.decision;
        let mut requestValue = json!({"decision":decision,"estimates":admission.estimates,"execution":Execution::request(&admission.execution)});
        if let Some(digest) = &admission.effectiveRequestDigest {
            requestValue["effectiveRequestDigest"] = json!(digest);
        }
        let request = bounded(&requestValue, crate::Limits::GATEWAY_ATTEMPT_REQUEST_BYTES)?;
        if let Some(row) = sqlx::query("SELECT Admission,Body FROM GatewayAttempts WHERE Id=?")
            .bind(&decision.attemptId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
        {
            if row.get::<String, _>("Admission") != request {
                return Err(Fault::new(
                    "gateway.attemptConflict",
                    "Attempt ID has different admission content",
                ));
            }
            return decode(row.get("Body"));
        }
        let call = callTransaction(&mut transaction, &decision.callId).await?;
        validateDecision(&call, decision)?;
        Selection::validateChoice(&mut transaction, &call, decision).await?;
        Execution::authorizeCall(&mut transaction, &call.spec).await?;
        Execution::checkWorkspace(&mut transaction, &call).await?;
        currentTarget(&mut transaction, decision).await?;
        let number = Retry::admit(&mut transaction, &call, decision).await?;
        let (executionBudget, workflowBudget, selectorBudget) = Execution::reserve(
            self,
            &mut transaction,
            &call,
            &admission.execution,
            decision,
        )
        .await?;
        let mut attempt = GatewayAttempt {
            attemptId: decision.attemptId.clone(),
            callId: decision.callId.clone(),
            number,
            state: GatewayAttemptState::Prepared,
            dispatchEvidence: GatewayDispatchEvidence::NotSent,
            decision: decision.clone(),
            reservations: Vec::new(),
            executionBudget,
            workflowBudget,
            selectorBudget,
            effectiveRequestDigest: admission.effectiveRequestDigest.clone(),
            createdAtUnixMs: decision.decidedAtUnixMs,
            dispatchedAtUnixMs: None,
            streamStartedAtUnixMs: None,
            remoteCapabilityId: None,
            settledAtUnixMs: None,
            usage: None,
            costs: None,
            priceSnapshot: None,
            errorCode: None,
            resultDigest: None,
        };
        attempt.priceSnapshot = Some(Accounting::prices(&mut transaction, &attempt).await?);
        Health::admit(
            &mut transaction,
            &call,
            &attempt,
            decision.decidedAtUnixMs,
            false,
        )
        .await?;
        sqlx::query("INSERT INTO GatewayAttempts(Id,CallId,Number,State,InstanceId,Consumer,CreatedMs,Admission,Body,BudgetAccount,BudgetSample,WorkflowJob,WorkflowStep,WorkflowSample) VALUES(?,?,?,'prepared',?,?,?,?,?,?,?,?,?,?)")
            .bind(&decision.attemptId).bind(&decision.callId).bind(number as i64).bind(&decision.target.instance.id).bind(&decision.consumer).bind(decision.decidedAtUnixMs as i64).bind(request).bind(encode(&attempt)?)
            .bind(attempt.executionBudget.as_ref().map(|value|&value.accountId)).bind(attempt.executionBudget.as_ref().map(|value|&value.reservationId))
            .bind(attempt.workflowBudget.as_ref().map(|value|&value.jobId)).bind(attempt.workflowBudget.as_ref().map(|value|&value.stepId)).bind(attempt.workflowBudget.as_ref().map(|value|&value.reservationId))
            .execute(&mut **transaction).await.map_err(database)?;
        OperationContext::prepare(&mut transaction, &call, &attempt).await?;
        attempt.reservations = Quota::reserve(
            &mut transaction,
            &call,
            &attempt,
            &admission.estimates,
            admission.bound.as_ref(),
        )
        .await?;
        saveAttempt(&mut transaction, &attempt).await?;
        transaction.commit().await.map_err(database)?;
        Ok(attempt)
    }
    async fn dispatchGatewayAttempt(&self, id: &str, timestamp: u64) -> Result<bool> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let mut attempt = attemptTransaction(&mut transaction, id).await?;
        if attempt.state != GatewayAttemptState::Prepared {
            return Ok(false);
        }
        if timestamp < attempt.createdAtUnixMs || timestamp > ArmillaryCore::Limits::EXACT_INTEGER {
            return Err(invalid("Invalid dispatch timestamp"));
        }
        let call = callTransaction(&mut transaction, &attempt.callId).await?;
        Execution::authorizeCall(&mut transaction, &call.spec).await?;
        Execution::checkWorkspace(&mut transaction, &call).await?;
        currentTarget(&mut transaction, &attempt.decision).await?;
        let budget = admittedReservation(&attempt);
        Execution::reserve(self, &mut transaction, &call, &budget, &attempt.decision).await?;
        OperationContext::check(&mut transaction, &call, &attempt).await?;
        Quota::recheck(&mut transaction, &call, &attempt, timestamp).await?;
        Health::admit(&mut transaction, &call, &attempt, timestamp, true).await?;
        attempt.state = GatewayAttemptState::Dispatched;
        attempt.dispatchEvidence = GatewayDispatchEvidence::MayHaveExecuted;
        attempt.dispatchedAtUnixMs = Some(timestamp);
        saveAttempt(&mut transaction, &attempt).await?;
        transaction.commit().await.map_err(database)?;
        Ok(true)
    }
    async fn checkpointCapability(&self, id: &str, remoteId: &str) -> Result<()> {
        if remoteId.is_empty() || remoteId.len() > 256 || remoteId.chars().any(char::is_control) {
            return Err(invalid("Invalid remote capability task ID"));
        }
        let mut tx = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let mut attempt = attemptTransaction(&mut tx, id).await?;
        let call = callTransaction(&mut tx, &attempt.callId).await?;
        if call.spec.intent.purpose != GatewayPurpose::Capability
            || attempt.state != GatewayAttemptState::Dispatched
            || attempt
                .remoteCapabilityId
                .as_deref()
                .is_some_and(|prior| prior != remoteId)
        {
            return Err(invalid("Remote receipt conflicts with its attempt"));
        }
        attempt.remoteCapabilityId = Some(remoteId.to_owned());
        saveAttempt(&mut tx, &attempt).await?;
        tx.commit().await.map_err(database)?;
        Ok(())
    }
    async fn checkCapabilityRetrieval(&self, id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(database)?;
        let attempt = attemptTransaction(&mut tx, id).await?;
        let call = callTransaction(&mut tx, &attempt.callId).await?;
        if call.spec.intent.purpose != GatewayPurpose::Capability
            || attempt.remoteCapabilityId.is_none()
            || !matches!(
                attempt.state,
                GatewayAttemptState::Dispatched | GatewayAttemptState::Uncertain
            )
        {
            return Err(invalid(
                "Attempt does not have a retrievable capability task",
            ));
        }
        Execution::authorizeCall(&mut tx, &call.spec).await?;
        Execution::checkWorkspace(&mut tx, &call).await?;
        currentTarget(&mut tx, &attempt.decision).await
    }
    async fn checkGatewayDispatch(&self, id: &str) -> Result<()> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let attempt = attemptTransaction(&mut transaction, id).await?;
        if attempt.state != GatewayAttemptState::Dispatched {
            return Err(Fault::new(
                "gateway.state",
                "Dispatch grant is no longer ready",
            ));
        }
        let call = callTransaction(&mut transaction, &attempt.callId).await?;
        Execution::authorizeCall(&mut transaction, &call.spec).await?;
        Execution::checkWorkspace(&mut transaction, &call).await?;
        OperationContext::check(&mut transaction, &call, &attempt).await?;
        let budget = admittedReservation(&attempt);
        Execution::reserve(self, &mut transaction, &call, &budget, &attempt.decision).await?;
        currentTarget(&mut transaction, &attempt.decision).await?;
        Health::admit(
            &mut transaction,
            &call,
            &attempt,
            crate::MemoryFederation::nowMs(),
            false,
        )
        .await?;
        Ok(())
    }
    async fn cancelPreparedGatewayAttempt(
        &self,
        id: &str,
        code: &str,
        timestamp: u64,
    ) -> Result<bool> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let attempt = attemptTransaction(&mut transaction, id).await?;
        if attempt.state != GatewayAttemptState::Prepared {
            return Ok(false);
        }
        Settlement::settleTransaction(
            &mut transaction,
            &GatewaySettlement {
                operationId: format!("unsent:{}", digest(id.as_bytes())),
                attemptId: id.into(),
                state: "cancelled".into(),
                dispatchEvidence: GatewayDispatchEvidence::NotSent,
                usage: GatewayUsage {
                    quantities: vec![],
                    raw: None,
                },
                costs: vec![],
                resultDigest: None,
                errorCode: Some(code.into()),
                settledAtUnixMs: timestamp,
            },
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(true)
    }
    async fn streamGatewayAttempt(&self, id: &str, timestamp: u64) -> Result<()> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let mut attempt = attemptTransaction(&mut transaction, id).await?;
        if !matches!(
            attempt.state,
            GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
        ) || attempt
            .dispatchedAtUnixMs
            .is_none_or(|sent| timestamp < sent)
            || timestamp > ArmillaryCore::Limits::EXACT_INTEGER
        {
            return Err(Fault::new(
                "gateway.state",
                "Attempt cannot enter streaming",
            ));
        }
        if attempt.streamStartedAtUnixMs.is_none() {
            attempt.streamStartedAtUnixMs = Some(timestamp);
        }
        attempt.state = GatewayAttemptState::Streaming;
        saveAttempt(&mut transaction, &attempt).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn acceptGatewayOperation(
        &self,
        response: &AcceptedResponse,
        authority: &DispatchAuthority,
    ) -> Result<()> {
        Settlement::acceptChecked(self, response, Some(authority)).await
    }
    async fn acceptGatewayResponse(&self, response: &AcceptedResponse) -> Result<()> {
        Settlement::accept(self, response).await
    }
    async fn gatewayResponse(&self, id: &str) -> Result<Option<AcceptedResponse>> {
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        body.as_deref().map(decode).transpose()
    }
    async fn settleGatewayAttempt(&self, value: &GatewaySettlement) -> Result<GatewayAttempt> {
        Settlement::settle(self, value).await
    }
    async fn gatewayAttempt(&self, id: &str) -> Result<GatewayAttempt> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        attemptTransaction(&mut transaction, id).await
    }
    async fn gatewayUsage(&self, query: &GatewayUsageQuery) -> Result<GatewayUsagePage> {
        Recovery::usage(self, query).await
    }
    async fn recoverGatewayAttempts(&self, timestamp: u64) -> Result<u64> {
        Recovery::recover(self, timestamp).await
    }
}

pub(crate) async fn confirmedAccount(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
    sample: &str,
    output: &ArmillaryCore::ModelOutput,
) -> Result<()> {
    let id: Option<String> = sqlx::query_scalar(
        "SELECT Id FROM GatewayAttempts WHERE BudgetAccount=? AND BudgetSample=?",
    )
    .bind(account)
    .bind(sample)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    if let Some(id) = id {
        Settlement::confirmModel(transaction, &id, output).await?;
    }
    Ok(())
}
pub(crate) async fn confirmedWorkflow(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
    path: &str,
    sample: &str,
    output: &ArmillaryCore::ModelOutput,
) -> Result<()> {
    let id:Option<String>=sqlx::query_scalar("SELECT Id FROM GatewayAttempts WHERE WorkflowJob=? AND WorkflowStep=? AND WorkflowSample=?").bind(job).bind(path).bind(sample).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(id) = id {
        Settlement::confirmModel(transaction, &id, output).await?;
    }
    Ok(())
}

impl Store {
    /// Gives up the stored result of a settled attempt that nothing reads again;
    /// its accounting stays.
    pub async fn discardGatewayResult(&self, attemptId: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query(
            "UPDATE GatewayResponses SET Body=json_set(Body,'$.payload',json('{}')) WHERE AttemptId=?",
        )
        .bind(attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Recheck the caller's actual lease/epoch before exposing an accepted result.
    pub async fn authorizeGatewayOwner(&self, authority: &DispatchAuthority) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        authorizeDispatch(&mut transaction, authority).await
    }
}

async fn validatePublishedRoute(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &GatewayRouteSnapshot,
) -> Result<()> {
    let route = &snapshot.route;
    if Gateway::config(
        transaction,
        Kinds::ROUTES,
        &version(&route.id, route.revision),
    )
    .await?
        != GatewayConfiguration::Routes(GatewayRouteConfig {
            kind: Kinds::ROUTES.into(),
            value: route.clone(),
        })
    {
        return Err(invalid("Frozen route is not its published revision"));
    }
    let GatewayConfiguration::Policies(policy) =
        Gateway::config(transaction, Kinds::POLICIES, &route.policy).await?
    else {
        return Err(invalid("Expected route policy"));
    };
    if policy.value != snapshot.policy {
        return Err(invalid("Frozen policy is not its published revision"));
    }
    for target in &snapshot.targets {
        let identity = targetIdentity(target);
        let policy = instancePolicy(target);
        let GatewayConfiguration::InstancePolicies(saved) = Gateway::config(
            transaction,
            Kinds::INSTANCE_POLICIES,
            &version(&policy.id, policy.revision),
        )
        .await?
        else {
            return Err(invalid("Expected instance policy"));
        };
        if saved.value != *policy {
            return Err(invalid("Frozen instance policy was changed"));
        }
        let (kind, reference) = ArmillaryCore::Gateway::targetReference(&identity.target);
        // Stored configurations compare in their typed form: a number keeps
        // its value, not the spelling it was published with.
        let stored = |value: Value| value.to_string();
        let changed = match target {
            GatewayFrozenTarget::Model(target) => {
                ArmillaryCore::Configuration::bindingInstance(
                    decode::<BackendInstance>(&stored(
                        Gateway::existing(transaction, "instances", &identity.instance).await?,
                    ))?,
                    target.model.binding.driver.as_ref(),
                ) != target.model.instance
                    || decode::<ModelBinding>(&stored(
                        Gateway::existing(transaction, kind, reference).await?,
                    ))? != target.model.binding
            }
            GatewayFrozenTarget::Capability(target) => {
                let capability = &target.capability.capability;
                if Gateway::existing(
                    transaction,
                    "capabilities",
                    &version(&capability.id, capability.revision),
                )
                .await?
                    != json!(capability)
                {
                    return Err(invalid("Frozen capability was changed"));
                }
                ArmillaryCore::Configuration::bindingInstance(
                    decode::<BackendInstance>(&stored(
                        Gateway::existing(transaction, "instances", &identity.instance).await?,
                    ))?,
                    target.capability.binding.driver.as_ref(),
                ) != target.capability.instance
                    || Gateway::existing(transaction, kind, reference).await?
                        != json!(target.capability.binding)
            }
        };
        if changed {
            return Err(invalid("Frozen backend or binding was changed"));
        }
    }

    Ok(())
}

impl Store {
    /// The next selection ordinal of a frozen Route, for strategies that
    /// rotate between candidates.
    pub async fn nextRouteOrdinal(&self, snapshot: &GatewayRouteSnapshot) -> Result<u64> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let ordinal = allocateRouteOrdinal(&mut transaction, snapshot).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(ordinal)
    }
}

async fn allocateRouteOrdinal(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &GatewayRouteSnapshot,
) -> Result<u64> {
    let route = &snapshot.route;
    let key = format!("{}@{}", route.id, route.revision);
    sqlx::query("INSERT OR IGNORE INTO GatewayRouteCounters(RouteKey,NextOrdinal) VALUES(?,0)")
        .bind(&key)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    let ordinal: i64 =
        sqlx::query_scalar("SELECT NextOrdinal FROM GatewayRouteCounters WHERE RouteKey=?")
            .bind(&key)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if ordinal >= ArmillaryCore::Limits::EXACT_INTEGER as i64 {
        return Err(invalid("Route ordinal exhausted"));
    }
    sqlx::query("UPDATE GatewayRouteCounters SET NextOrdinal=NextOrdinal+1 WHERE RouteKey=?")
        .bind(key)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(ordinal as u64)
}

/// Shared trusted execution guard, also used by independent network tools.
pub(crate) async fn authorizeDispatch(
    transaction: &mut Transaction<'_, Sqlite>,
    authority: &DispatchAuthority,
) -> Result<()> {
    Execution::authorize(
        transaction,
        &GatewayCallIntent {
            callId: "authorization".into(),
            owner: authority.owner.clone(),
            executionFence: authority.fence.clone(),
            consumer: "authorization".into(),
            purpose: GatewayPurpose::Capability,
            requestDigest: "0".repeat(64),
            createdAtUnixMs: 0,
        },
        None,
    )
    .await
}

/// Keep a cancelled/expired remote result from entering a journal after acceptance.
pub(crate) async fn guardRemoteCommit(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
) -> Result<()> {
    let row = sqlx::query("SELECT json_extract(o.Body,'$.cancelReason') AS Reason,c.DeadlineMs FROM GatewayRemoteOperations o LEFT JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId WHERE o.AttemptId=?")
        .bind(id).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(row) = row {
        if row.get::<Option<String>, _>("Reason").is_some() {
            return Err(Fault::cancelled());
        }
        let deadline = row
            .get::<Option<i64>, _>("DeadlineMs")
            .ok_or_else(|| invalid("Remote result has no original deadline"))?;
        if deadline as u64 <= crate::MemoryFederation::nowMs() {
            return Err(Fault::new(
                "budget.timeout",
                "Original remote inference deadline expired",
            ));
        }
    }
    Ok(())
}
pub(crate) async fn guardRemoteAccountCommit(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
    sample: &str,
) -> Result<()> {
    let id: Option<String> = sqlx::query_scalar("SELECT a.Id FROM GatewayAttempts a JOIN GatewayRemoteOperations o ON o.AttemptId=a.Id WHERE a.BudgetAccount=? AND a.BudgetSample=?")
        .bind(account).bind(sample).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(id) = id {
        guardRemoteCommit(transaction, &id).await?;
    }
    Ok(())
}

impl Store {
    /// Records the models a probe of `instance` listed.
    pub async fn recordProbedModels(
        &self,
        instance: &VersionRef,
        models: Vec<String>,
        details: Option<
            std::collections::BTreeMap<String, ArmillaryProtocol::GatewayDiscoveredModel>,
        >,
        capabilities: Option<Value>,
        timestamp: u64,
    ) -> Result<()> {
        Health::recordModels(self, instance, models, details, capabilities, timestamp).await
    }
}
