use super::*;
use ArmillaryCore::Gateway::Health::*;

async fn policy(
    transaction: &mut Transaction<'_, Sqlite>,
    instance: &VersionRef,
) -> Result<Option<GatewayInstancePolicy>> {
    let id: Option<String> = sqlx::query_scalar(
        "SELECT ConfigId FROM GatewayInstances WHERE InstanceId=? ORDER BY InstanceRevision DESC LIMIT 1",
    )
    .bind(&instance.id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    let Some(id) = id else { return Ok(None) };
    let GatewayConfiguration::InstancePolicies(policy) =
        Gateway::latest(transaction, Kinds::INSTANCE_POLICIES, &id).await?
    else {
        return Err(invalid("Expected instance policy"));
    };
    Ok(Some(policy.value))
}
async fn state(transaction: &mut Transaction<'_, Sqlite>, id: &str) -> Result<HealthState> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayHealth WHERE InstanceId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    body.as_deref()
        .map(decode)
        .transpose()
        .map(Option::unwrap_or_default)
}
/// Keeps the model list a successful probe returned; a failed probe keeps the previous one.
pub(super) async fn recordModels(
    store: &Store,
    instance: &VersionRef,
    models: Vec<String>,
    details: Option<std::collections::BTreeMap<String, ArmillaryProtocol::GatewayDiscoveredModel>>,
    capabilities: Option<Value>,
    timestamp: u64,
) -> Result<()> {
    let mut transaction = store.write.begin(&store.pool).await.map_err(database)?;
    let mut current = state(&mut transaction, &instance.id).await?;
    current.probedModels = Some(ProbedModels {
        instanceRevision: instance.revision,
        models,
        details,
        atMs: timestamp,
        capabilities,
    });
    save(&mut transaction, &instance.id, &current).await?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
async fn save(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
    state: &HealthState,
) -> Result<()> {
    sqlx::query("INSERT INTO GatewayHealth(InstanceId,Body) VALUES(?,?) ON CONFLICT(InstanceId) DO UPDATE SET Body=excluded.Body")
        .bind(id).bind(encode(state)?).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}
fn scopes(instance: &VersionRef, policy: Option<&GatewayInstancePolicy>) -> Vec<String> {
    let mut keys = vec![format!("instance:{}", instance.id)];
    if let Some(group) = policy.and_then(|policy| policy.quotaGroup.as_ref()) {
        keys.push(format!("account:{}", group.id));
    }
    keys
}
async fn cooldown(
    transaction: &mut Transaction<'_, Sqlite>,
    keys: &[String],
) -> Result<Option<u64>> {
    let mut until = None;
    for key in keys {
        let value: Option<i64> =
            sqlx::query_scalar("SELECT UntilMs FROM GatewayCooldowns WHERE Scope=?")
                .bind(key)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        until = until.max(value.map(|value| value as u64));
    }
    Ok(until)
}
pub(super) async fn view(
    transaction: &mut Transaction<'_, Sqlite>,
    instance: &VersionRef,
    timestamp: u64,
) -> Result<HealthView> {
    if timestamp > ArmillaryCore::Limits::EXACT_INTEGER {
        return Err(invalid("Invalid health timestamp"));
    }
    let policy = policy(transaction, instance).await?;
    let state = state(transaction, &instance.id).await?;
    Ok(HealthView {
        instanceId: instance.id.clone(),
        circuitEnabled: policy
            .as_ref()
            .and_then(|policy| policy.circuit.as_ref())
            .is_some_and(|circuit| circuit.enabled),
        badge: state.badge(timestamp).into(),
        state,
        cooldownUntilMs: cooldown(transaction, &scopes(instance, policy.as_ref())).await?,
    })
}
/// Only the durable send transaction claims a half-open trial or a probe slot.
pub(super) async fn admit(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    attempt: &GatewayAttempt,
    timestamp: u64,
    claim: bool,
) -> Result<()> {
    let instance = &attempt.decision.target.instance;
    let policy = policy(transaction, instance).await?;
    if let Some(until) = cooldown(transaction, &scopes(instance, policy.as_ref()))
        .await?
        .filter(|until| *until > timestamp)
    {
        return Err(
            Fault::new("gateway.cooldown", "Provider cooldown is active")
                .param("untilUnixMs", until),
        );
    }
    let mut state = state(transaction, &instance.id).await?;
    if call.spec.intent.purpose == GatewayPurpose::Probe {
        let manual = call.spec.intent.consumer == crate::MANUAL_PROBE_CONSUMER;
        let conf = policy
            .as_ref()
            .and_then(|policy| policy.probe.as_ref())
            .filter(|probe| probe.enabled);
        if conf.is_none() && !manual {
            return Err(Fault::new(
                "gateway.probeDisabled",
                "Probing requires explicit instance configuration",
            ));
        }
        // Scheduled probes keep the configured interval; a manual probe only waits a short gap.
        let interval = if manual {
            crate::MANUAL_PROBE_GAP_SECONDS
        } else {
            conf.expect("checked").intervalSeconds
        };
        if state
            .probe
            .as_deref()
            .is_some_and(|id| id != attempt.attemptId)
            || (state.probe.as_deref() != Some(&attempt.attemptId)
                && state
                    .lastProbeAtMs
                    .is_some_and(|last| timestamp < last.saturating_add(interval * 1000)))
        {
            return Err(Fault::new(
                "gateway.probeInterval",
                "Probe is already running or not due",
            ));
        }
        if claim {
            state.probe = Some(attempt.attemptId.clone());
            state.lastProbeAtMs = Some(timestamp);
        }
    } else if policy
        .as_ref()
        .and_then(|policy| policy.circuit.as_ref())
        .is_some_and(|circuit| circuit.enabled)
    {
        if state
            .trial
            .as_deref()
            .is_some_and(|id| id != attempt.attemptId)
            || (state.trial.as_deref() != Some(&attempt.attemptId)
                && state.openUntilMs.is_some_and(|until| until > timestamp))
        {
            return Err(Fault::new(
                "gateway.circuitOpen",
                "Instance circuit is open or a trial is running",
            ));
        }
        if claim && state.openUntilMs.is_some() {
            state.trial = Some(attempt.attemptId.clone());
        }
    }
    if claim {
        save(transaction, &instance.id, &state).await?;
    }
    Ok(())
}
pub(super) async fn outcome(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
    ok: Option<bool>,
    timestamp: u64,
) -> Result<()> {
    let inserted = sqlx::query("INSERT OR IGNORE INTO GatewayHealthOutcomes(AttemptId) VALUES(?)")
        .bind(&attempt.attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?
        .rows_affected();
    if inserted == 0 {
        return Ok(());
    }
    let call = callTransaction(transaction, &attempt.callId).await?;
    let instance = &attempt.decision.target.instance;
    let policy = policy(transaction, instance).await?;
    let mut state = state(transaction, &instance.id).await?;
    if call.spec.intent.purpose == GatewayPurpose::Probe {
        if state.probe.as_deref() == Some(&attempt.attemptId) {
            state.probe = None;
        }
        if let Some(ok) = ok {
            state.lastProbeOk = Some(ok);
        }
    } else {
        state.outcome(
            &attempt.attemptId,
            ok,
            timestamp,
            policy.as_ref().and_then(|policy| policy.circuit.as_ref()),
        );
    }
    save(transaction, &instance.id, &state).await
}
pub(super) async fn failure(
    store: &Store,
    id: &str,
    fact: &FailureRecord,
) -> Result<GatewayAttempt> {
    if fact.errorCode.is_empty()
        || fact.errorCode.len() > 128
        || fact.atUnixMs > ArmillaryCore::Limits::EXACT_INTEGER
        || fact.evidence.retryAfterMs.is_some_and(|retryAfter| {
            retryAfter > ArmillaryCore::Limits::EXACT_INTEGER - fact.atUnixMs
        })
    {
        return Err(invalid("Invalid driver failure evidence"));
    }
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let attempt = attemptTransaction(&mut transaction, id).await?;
    let body = encode(fact)?;
    let old: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    if let Some(old) = old {
        if old != body {
            return Err(Fault::new(
                "gateway.failureConflict",
                "Failure evidence is immutable",
            ));
        }
        return Ok(attempt);
    }
    let hasResponse: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if hasResponse {
        return Err(Fault::new(
            "gateway.resultConflict",
            "An accepted response cannot be replaced by driver failure",
        ));
    }
    if !matches!(
        attempt.state,
        GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
    ) || attempt
        .dispatchedAtUnixMs
        .is_none_or(|sent| fact.atUnixMs < sent)
    {
        return Err(Fault::new(
            "gateway.state",
            "Attempt cannot accept driver failure",
        ));
    }

    sqlx::query("INSERT INTO GatewayFailures(AttemptId,Body) VALUES(?,?)")
        .bind(id)
        .bind(body)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    if let Some(delay) = fact.evidence.retryAfterMs {
        let policy = policy(&mut transaction, &attempt.decision.target.instance).await?;
        let mut keys = scopes(&attempt.decision.target.instance, policy.as_ref());
        // A policy edit while the request was in flight must not erase the
        // original upstream account's cooldown for its other credentials.
        if let Some(reference) = &attempt.decision.instancePolicy
            && let GatewayConfiguration::InstancePolicies(frozen) =
                Gateway::config(&mut transaction, Kinds::INSTANCE_POLICIES, reference).await?
            && let Some(group) = frozen.value.quotaGroup
        {
            keys.push(format!("account:{}", group.id));
        }
        keys.sort();
        keys.dedup();
        for scope in keys {
            sqlx::query("INSERT INTO GatewayCooldowns(Scope,UntilMs) VALUES(?,?) ON CONFLICT(Scope) DO UPDATE SET UntilMs=MAX(UntilMs,excluded.UntilMs)")
                .bind(scope).bind((fact.atUnixMs + delay) as i64).execute(&mut **transaction).await.map_err(database)?;
        }
    }
    // Failure evidence and provider cooldown survive derived accounting failure.
    savepoint(&mut transaction, "gatewayFailureAccounting").await?;
    let derived = async {
        let observed = Accounting::observed(&mut transaction, &attempt.attemptId).await?;
        Settlement::settleTransaction(
            &mut transaction,
            &failureSettlement(&attempt, fact, observed)?,
        )
        .await
    }
    .await;
    let result = match endSavepoint(&mut transaction, "gatewayFailureAccounting", derived).await? {
        Ok(done) => done,
        Err(error) => {
            let mut pending = attempt.clone();
            pending.errorCode = Some("gateway.accountingPending".into());
            saveAttempt(&mut transaction, &pending).await?;
            sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
                .bind(error.code)
                .bind(id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            pending
        }
    };
    transaction.commit().await.map_err(database)?;
    Ok(result)
}
pub(super) fn failureSettlement(
    attempt: &GatewayAttempt,
    fact: &FailureRecord,
    observed: Option<GatewayUsage>,
) -> Result<GatewaySettlement> {
    let id = &attempt.attemptId;
    let safe = observed.is_none()
        && fact.evidence.kind != FailureKind::Unknown
        && attempt.streamStartedAtUnixMs.is_none()
        && fact.errorCode != "run.cancelled";
    let usage = ArmillaryCore::Gateway::Accounting::observedUsage(observed);
    Ok(GatewaySettlement {
        operationId: format!("failure:{}", digest(id.as_bytes())),
        attemptId: id.clone(),
        state: if safe { "settled" } else { "uncertain" }.into(),
        dispatchEvidence: if !safe {
            GatewayDispatchEvidence::MayHaveExecuted
        } else if fact.evidence.kind == FailureKind::BeforeRequest {
            GatewayDispatchEvidence::NotSent
        } else {
            GatewayDispatchEvidence::ProviderRejected
        },
        costs: if safe {
            vec![]
        } else {
            ArmillaryCore::Gateway::Accounting::attemptEstimate(attempt, &usage)?
        },
        usage,
        resultDigest: None,
        errorCode: Some(fact.errorCode.clone()),
        settledAtUnixMs: fact.atUnixMs,
    })
}
