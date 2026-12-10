//! Durable inference identity and admission. No provider request is made here.
use super::*;
use armillaryCore::gateway::{amount::Amount, invalid, kinds, ledger::*, snapshot::*};
mod accounting;
mod candidates;
mod execution;
mod health;
mod operationCleanup;
mod operationContext;
mod operationFrames;
mod operationRecovery;
mod operationRequest;
mod operationTerminal;
mod operations;
mod quota;
pub(super) mod recovery;
mod retry;
mod scopes;
pub(crate) mod selection;
mod selectors;
mod settlement;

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
    let body: Option<String> = sqlx::query_scalar("SELECT body FROM gatewayCalls WHERE id=?")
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
    let body: Option<String> = sqlx::query_scalar("SELECT body FROM gatewayAttempts WHERE id=?")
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
    validate("GatewayAttempt", &json!(attempt)).map_err(invalid)?;
    sqlx::query("UPDATE gatewayAttempts SET body=?,state=? WHERE id=?")
        .bind(encode(attempt)?)
        .bind(wire(&attempt.state)?)
        .bind(&attempt.attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
fn validateDecision(call: &CallRecord, decision: &GatewayRouteDecision) -> Result<()> {
    validate("GatewayRouteDecision", &json!(decision)).map_err(invalid)?;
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
        "SELECT configId FROM gatewayInstances WHERE instanceId=? ORDER BY instanceRevision DESC LIMIT 1",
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
            gateway::latest(transaction, kinds::ROUTES, &route.id).await?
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
            gateway::latest(transaction, kinds::INSTANCE_POLICIES, &policy.id).await?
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
        gateway::existing(transaction, "instances", &decision.target.instance).await?,
    )
    .map_err(database)?;
    // A binding may name a driver of the instance's family; a probe uses the instance driver.
    let driver = match &decision.target.target {
        GatewayTargetRef::Instance(_) => None,
        target => {
            let (kind, reference) = armillaryCore::gateway::targetReference(target);
            gateway::existing(transaction, kind, reference).await?["driver"]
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
    let (kind, reference) = armillaryCore::gateway::targetReference(&decision.target.target);
    let binding = gateway::existing(transaction, kind, reference).await?;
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
        initial: &armillaryCore::gateway::operations::RemoteInitialResponse,
        timestamp: u64,
    ) -> Result<()> {
        operationFrames::initial(self, id, initial, timestamp).await
    }
    async fn gatewayInitialResponse(
        &self,
        id: &str,
        operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        operationFrames::loadInitial(self, id, operation).await
    }

    fn supportsRemoteStream(&self) -> bool {
        true
    }
    async fn checkpointGatewayFrame(
        &self,
        id: &str,
        frame: &armillaryCore::gateway::operations::RemoteStreamFrame,
        timestamp: u64,
    ) -> Result<()> {
        operationFrames::checkpoint(self, id, frame, timestamp).await
    }
    async fn gatewayOperationFrames(
        &self,
        id: &str,
        operation: &ModelOperationResult,
    ) -> Result<Vec<NativeStreamEvent>> {
        operationFrames::load(self, id, operation).await
    }

    async fn authorizeGatewayCleanup(
        &self,
        id: &str,
        timestamp: u64,
    ) -> Result<Option<armillaryCore::gateway::operations::RemoteOperation>> {
        operationCleanup::authorize(self, id, timestamp).await
    }

    async fn bindGatewayOperationRequest(
        &self,
        id: &str,
        request: &armillaryCore::gateway::operations::RemoteModelRequest,
    ) -> Result<()> {
        operationRequest::bind(self, id, request).await
    }
    async fn gatewayOperationRequest(
        &self,
        id: &str,
    ) -> Result<armillaryCore::gateway::operations::RemoteModelRequest> {
        operationRequest::load(self, id).await
    }

    async fn authorizeGatewayOperation(
        &self,
        id: &str,
        authority: &DispatchAuthority,
    ) -> Result<armillaryCore::gateway::operations::RemoteOperationAccess> {
        operationContext::authorize(self, id, authority).await
    }

    async fn terminateGatewayOperation(
        &self,
        id: &str,
        receipt: &armillaryCore::gateway::operations::RemoteTermination,
        timestamp: u64,
    ) -> Result<()> {
        operationTerminal::terminate(self, id, receipt, timestamp).await
    }

    async fn cancelGatewayOperation(&self, id: &str, reason: &str, timestamp: u64) -> Result<()> {
        operations::cancel(self, id, reason, timestamp).await
    }
    async fn checkpointGatewayOperation(
        &self,
        id: &str,
        operation: &ModelOperationResult,
        timestamp: u64,
    ) -> Result<()> {
        operations::checkpoint(self, id, operation, timestamp).await
    }
    async fn gatewayOperation(
        &self,
        id: &str,
    ) -> Result<Option<armillaryCore::gateway::operations::RemoteOperation>> {
        operations::load(self, id).await
    }
    async fn observeGatewayUsage(&self, id: &str, usage: &GatewayUsage) -> Result<()> {
        accounting::observe(self, id, usage).await
    }
    async fn gatewayHealth(
        &self,
        instance: &VersionRef,
        timestamp: u64,
    ) -> Result<armillaryCore::gateway::health::HealthView> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        health::view(&mut transaction, instance, timestamp).await
    }
    async fn failGatewayAttempt(
        &self,
        id: &str,
        fact: &armillaryCore::gateway::health::FailureRecord,
    ) -> Result<GatewayAttempt> {
        health::failure(self, id, fact).await
    }
    async fn latestGatewayAttempt(&self, call: &str) -> Result<Option<GatewayAttempt>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        retry::latest(&mut transaction, call).await
    }
    async fn acceptGatewayCall(&self, spec: &CallSpec) -> Result<CallRecord> {
        validate("GatewayCallIntent", &json!(spec.intent)).map_err(invalid)?;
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
                validate("GatewayTargetIdentity", &json!(target)).map_err(invalid)?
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
        let request = bounded(spec, crate::limits::GATEWAY_RECORD_BYTES)?;
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        if let Some(row) = sqlx::query("SELECT request,body FROM gatewayCalls WHERE id=?")
            .bind(&spec.intent.callId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
        {
            if row.get::<String, _>("request") != request {
                return Err(Fault::new(
                    "gateway.callConflict",
                    "Call ID has different accepted content",
                ));
            }
            return decode(row.get("body"));
        }
        execution::authorizeCall(&mut transaction, spec).await?;
        let ordinal = if let Some(snapshot) = &spec.route {
            validatePublishedRoute(&mut transaction, snapshot).await?;
            if let Some(id) = &spec.selectionId {
                let selected = selection::load(&mut transaction, id).await?;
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
            workspaceId: execution::workspace(&mut transaction, &spec.intent).await?,
        };
        sqlx::query(
            "INSERT INTO gatewayCalls(id,request,body,consumer,createdMs) VALUES(?,?,?,?,?)",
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
        selection::validateChoice(&mut transaction, &call, decision).await?;
        scopes::required(&mut transaction, &call, decision).await
    }
    async fn prepareGatewayAttempt(&self, admission: &Admission) -> Result<GatewayAttempt> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let decision = &admission.decision;
        let mut requestValue = json!({"decision":decision,"estimates":admission.estimates,"execution":execution::request(&admission.execution)});
        if let Some(digest) = &admission.effectiveRequestDigest {
            requestValue["effectiveRequestDigest"] = json!(digest);
        }
        let request = bounded(&requestValue, crate::limits::GATEWAY_ATTEMPT_REQUEST_BYTES)?;
        if let Some(row) = sqlx::query("SELECT admission,body FROM gatewayAttempts WHERE id=?")
            .bind(&decision.attemptId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
        {
            if row.get::<String, _>("admission") != request {
                return Err(Fault::new(
                    "gateway.attemptConflict",
                    "Attempt ID has different admission content",
                ));
            }
            return decode(row.get("body"));
        }
        let call = callTransaction(&mut transaction, &decision.callId).await?;
        validateDecision(&call, decision)?;
        selection::validateChoice(&mut transaction, &call, decision).await?;
        execution::authorizeCall(&mut transaction, &call.spec).await?;
        execution::checkWorkspace(&mut transaction, &call).await?;
        currentTarget(&mut transaction, decision).await?;
        let number = retry::admit(&mut transaction, &call, decision).await?;
        let (executionBudget, workflowBudget, selectorBudget) = execution::reserve(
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
        attempt.priceSnapshot = Some(accounting::prices(&mut transaction, &attempt).await?);
        health::admit(
            &mut transaction,
            &call,
            &attempt,
            decision.decidedAtUnixMs,
            false,
        )
        .await?;
        sqlx::query("INSERT INTO gatewayAttempts(id,callId,number,state,instanceId,consumer,createdMs,admission,body,budgetAccount,budgetSample,workflowJob,workflowStep,workflowSample) VALUES(?,?,?,'prepared',?,?,?,?,?,?,?,?,?,?)")
            .bind(&decision.attemptId).bind(&decision.callId).bind(number as i64).bind(&decision.target.instance.id).bind(&decision.consumer).bind(decision.decidedAtUnixMs as i64).bind(request).bind(encode(&attempt)?)
            .bind(attempt.executionBudget.as_ref().map(|value|&value.accountId)).bind(attempt.executionBudget.as_ref().map(|value|&value.reservationId))
            .bind(attempt.workflowBudget.as_ref().map(|value|&value.jobId)).bind(attempt.workflowBudget.as_ref().map(|value|&value.stepId)).bind(attempt.workflowBudget.as_ref().map(|value|&value.reservationId))
            .execute(&mut **transaction).await.map_err(database)?;
        operationContext::prepare(&mut transaction, &call, &attempt).await?;
        attempt.reservations = quota::reserve(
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
        if timestamp < attempt.createdAtUnixMs || timestamp > armillaryCore::limits::EXACT_INTEGER {
            return Err(invalid("Invalid dispatch timestamp"));
        }
        let call = callTransaction(&mut transaction, &attempt.callId).await?;
        execution::authorizeCall(&mut transaction, &call.spec).await?;
        execution::checkWorkspace(&mut transaction, &call).await?;
        currentTarget(&mut transaction, &attempt.decision).await?;
        let budget = admittedReservation(&attempt);
        execution::reserve(self, &mut transaction, &call, &budget, &attempt.decision).await?;
        operationContext::check(&mut transaction, &call, &attempt).await?;
        quota::recheck(&mut transaction, &call, &attempt, timestamp).await?;
        health::admit(&mut transaction, &call, &attempt, timestamp, true).await?;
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
        execution::authorizeCall(&mut tx, &call.spec).await?;
        execution::checkWorkspace(&mut tx, &call).await?;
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
        execution::authorizeCall(&mut transaction, &call.spec).await?;
        execution::checkWorkspace(&mut transaction, &call).await?;
        operationContext::check(&mut transaction, &call, &attempt).await?;
        let budget = admittedReservation(&attempt);
        execution::reserve(self, &mut transaction, &call, &budget, &attempt.decision).await?;
        currentTarget(&mut transaction, &attempt.decision).await?;
        health::admit(
            &mut transaction,
            &call,
            &attempt,
            crate::memoryFederation::nowMs(),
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
        settlement::settleTransaction(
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
            || timestamp > armillaryCore::limits::EXACT_INTEGER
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
        settlement::acceptChecked(self, response, Some(authority)).await
    }
    async fn acceptGatewayResponse(&self, response: &AcceptedResponse) -> Result<()> {
        settlement::accept(self, response).await
    }
    async fn gatewayResponse(&self, id: &str) -> Result<Option<AcceptedResponse>> {
        let body: Option<String> =
            sqlx::query_scalar("SELECT body FROM gatewayResponses WHERE attemptId=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        body.as_deref().map(decode).transpose()
    }
    async fn settleGatewayAttempt(&self, value: &GatewaySettlement) -> Result<GatewayAttempt> {
        settlement::settle(self, value).await
    }
    async fn gatewayAttempt(&self, id: &str) -> Result<GatewayAttempt> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        attemptTransaction(&mut transaction, id).await
    }
    async fn gatewayUsage(&self, query: &GatewayUsageQuery) -> Result<GatewayUsagePage> {
        recovery::usage(self, query).await
    }
    async fn recoverGatewayAttempts(&self, timestamp: u64) -> Result<u64> {
        recovery::recover(self, timestamp).await
    }
}

pub(crate) async fn confirmedAccount(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
    sample: &str,
    output: &armillaryCore::ModelOutput,
) -> Result<()> {
    let id: Option<String> = sqlx::query_scalar(
        "SELECT id FROM gatewayAttempts WHERE budgetAccount=? AND budgetSample=?",
    )
    .bind(account)
    .bind(sample)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    if let Some(id) = id {
        settlement::confirmModel(transaction, &id, output).await?;
    }
    Ok(())
}
pub(crate) async fn confirmedWorkflow(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
    path: &str,
    sample: &str,
    output: &armillaryCore::ModelOutput,
) -> Result<()> {
    let id:Option<String>=sqlx::query_scalar("SELECT id FROM gatewayAttempts WHERE workflowJob=? AND workflowStep=? AND workflowSample=?").bind(job).bind(path).bind(sample).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(id) = id {
        settlement::confirmModel(transaction, &id, output).await?;
    }
    Ok(())
}

impl Store {
    /// Gives up the stored result of a settled attempt that nothing reads again;
    /// its accounting stays.
    pub async fn discardGatewayResult(&self, attemptId: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query(
            "UPDATE gatewayResponses SET body=json_set(body,'$.payload',json('{}')) WHERE attemptId=?",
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
    if gateway::config(
        transaction,
        kinds::ROUTES,
        &version(&route.id, route.revision),
    )
    .await?
        != GatewayConfiguration::Routes(GatewayRouteConfig {
            kind: kinds::ROUTES.into(),
            value: route.clone(),
        })
    {
        return Err(invalid("Frozen route is not its published revision"));
    }
    let GatewayConfiguration::Policies(policy) =
        gateway::config(transaction, kinds::POLICIES, &route.policy).await?
    else {
        return Err(invalid("Expected route policy"));
    };
    if policy.value != snapshot.policy {
        return Err(invalid("Frozen policy is not its published revision"));
    }
    for target in &snapshot.targets {
        let identity = targetIdentity(target);
        let policy = instancePolicy(target);
        let GatewayConfiguration::InstancePolicies(saved) = gateway::config(
            transaction,
            kinds::INSTANCE_POLICIES,
            &version(&policy.id, policy.revision),
        )
        .await?
        else {
            return Err(invalid("Expected instance policy"));
        };
        if saved.value != *policy {
            return Err(invalid("Frozen instance policy was changed"));
        }
        let (kind, reference) = armillaryCore::gateway::targetReference(&identity.target);
        // Stored configurations compare in their typed form: a number keeps
        // its value, not the spelling it was published with.
        let stored = |value: Value| value.to_string();
        let changed = match target {
            GatewayFrozenTarget::Model(target) => {
                armillaryCore::configuration::bindingInstance(
                    decode::<BackendInstance>(&stored(
                        gateway::existing(transaction, "instances", &identity.instance).await?,
                    ))?,
                    target.model.binding.driver.as_ref(),
                ) != target.model.instance
                    || decode::<ModelBinding>(&stored(
                        gateway::existing(transaction, kind, reference).await?,
                    ))? != target.model.binding
            }
            GatewayFrozenTarget::Capability(target) => {
                let capability = &target.capability.capability;
                if gateway::existing(
                    transaction,
                    "capabilities",
                    &version(&capability.id, capability.revision),
                )
                .await?
                    != json!(capability)
                {
                    return Err(invalid("Frozen capability was changed"));
                }
                armillaryCore::configuration::bindingInstance(
                    decode::<BackendInstance>(&stored(
                        gateway::existing(transaction, "instances", &identity.instance).await?,
                    ))?,
                    target.capability.binding.driver.as_ref(),
                ) != target.capability.instance
                    || gateway::existing(transaction, kind, reference).await?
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
    sqlx::query("INSERT OR IGNORE INTO gatewayRouteCounters(routeKey,nextOrdinal) VALUES(?,0)")
        .bind(&key)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    let ordinal: i64 =
        sqlx::query_scalar("SELECT nextOrdinal FROM gatewayRouteCounters WHERE routeKey=?")
            .bind(&key)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if ordinal >= armillaryCore::limits::EXACT_INTEGER as i64 {
        return Err(invalid("Route ordinal exhausted"));
    }
    sqlx::query("UPDATE gatewayRouteCounters SET nextOrdinal=nextOrdinal+1 WHERE routeKey=?")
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
    execution::authorize(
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
    let row = sqlx::query("SELECT json_extract(o.body,'$.cancelReason') AS reason,c.deadlineMs FROM gatewayRemoteOperations o LEFT JOIN gatewayOperationContexts c ON c.attemptId=o.attemptId WHERE o.attemptId=?")
        .bind(id).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(row) = row {
        if row.get::<Option<String>, _>("reason").is_some() {
            return Err(Fault::cancelled());
        }
        let deadline = row
            .get::<Option<i64>, _>("deadlineMs")
            .ok_or_else(|| invalid("Remote result has no original deadline"))?;
        if deadline as u64 <= crate::memoryFederation::nowMs() {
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
    let id: Option<String> = sqlx::query_scalar("SELECT a.id FROM gatewayAttempts a JOIN gatewayRemoteOperations o ON o.attemptId=a.id WHERE a.budgetAccount=? AND a.budgetSample=?")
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
            std::collections::BTreeMap<String, armillaryProtocol::GatewayDiscoveredModel>,
        >,
        capabilities: Option<Value>,
        timestamp: u64,
    ) -> Result<()> {
        health::recordModels(self, instance, models, details, capabilities, timestamp).await
    }
}
