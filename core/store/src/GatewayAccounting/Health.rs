use super::*;
use ArmillaryServerPorts::Gateway::Health::*;

pub(crate) async fn Policy(
    Transaction: &mut Transaction<'_, Sqlite>,
    Instance: &VersionRef,
) -> Result<Option<GatewayInstancePolicy>> {
    let Id: Option<String> =
        sqlx::query_scalar("SELECT ConfigId FROM GatewayInstances WHERE InstanceId=?")
            .bind(&Instance.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Some(Id) = Id else { return Ok(None) };
    let GatewayConfiguration::InstancePolicies(Policy) =
        Gateway::Latest(Transaction, Kinds::InstancePolicies, &Id).await?
    else {
        return Err(Invalid("Expected instance policy"));
    };
    Ok(Some(Policy.Value))
}
pub(crate) async fn State(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<HealthState> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayHealth WHERE InstanceId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Body.as_deref()
        .map(Decode)
        .transpose()
        .map(Option::unwrap_or_default)
}
/// Keeps the model list a successful probe returned; a failed probe keeps the previous one.
pub(super) async fn RecordModels(
    Store: &Store,
    Instance: &VersionRef,
    Models: Vec<String>,
    Details: Option<std::collections::BTreeMap<String, ArmillaryProtocol::GatewayDiscoveredModel>>,
    Capabilities: Option<Value>,
    Timestamp: u64,
) -> Result<()> {
    let mut Transaction = Store.Write.Begin(&Store.Pool).await.map_err(Database)?;
    let mut Current = State(&mut Transaction, &Instance.Id).await?;
    Current.ProbedModels = Some(ProbedModels {
        InstanceRevision: Instance.Revision,
        Models,
        Details,
        AtMs: Timestamp,
        Capabilities,
    });
    Save(&mut Transaction, &Instance.Id, &Current).await?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
async fn Save(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
    State: &HealthState,
) -> Result<()> {
    sqlx::query("INSERT INTO GatewayHealth(InstanceId,Body) VALUES(?,?) ON CONFLICT(InstanceId) DO UPDATE SET Body=excluded.Body")
        .bind(Id).bind(Encode(State)?).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}
fn Scopes(Instance: &VersionRef, Policy: Option<&GatewayInstancePolicy>) -> Vec<String> {
    let mut Keys = vec![format!("instance:{}", Instance.Id)];
    if let Some(Group) = Policy.and_then(|Policy| Policy.QuotaGroup.as_ref()) {
        Keys.push(format!("account:{}", Group.Id));
    }
    Keys
}
async fn Cooldown(
    Transaction: &mut Transaction<'_, Sqlite>,
    Keys: &[String],
) -> Result<Option<u64>> {
    let mut Until = None;
    for Key in Keys {
        let Value: Option<i64> =
            sqlx::query_scalar("SELECT UntilMs FROM GatewayCooldowns WHERE Scope=?")
                .bind(Key)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        Until = Until.max(Value.map(|Value| Value as u64));
    }
    Ok(Until)
}
pub(super) async fn View(
    Transaction: &mut Transaction<'_, Sqlite>,
    Instance: &VersionRef,
    Timestamp: u64,
) -> Result<HealthView> {
    if Timestamp > ArmillaryServerPorts::Limits::ExactInteger {
        return Err(Invalid("Invalid health timestamp"));
    }
    let Policy = Policy(Transaction, Instance).await?;
    let State = State(Transaction, &Instance.Id).await?;
    Ok(HealthView {
        InstanceId: Instance.Id.clone(),
        CircuitEnabled: Policy
            .as_ref()
            .and_then(|Policy| Policy.Circuit.as_ref())
            .is_some_and(|Circuit| Circuit.Enabled),
        Badge: State.Badge(Timestamp).into(),
        State,
        CooldownUntilMs: Cooldown(Transaction, &Scopes(Instance, Policy.as_ref())).await?,
    })
}
/// Only the durable send transaction claims a half-open trial or a probe slot.
pub(super) async fn Admit(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Attempt: &GatewayAttempt,
    Timestamp: u64,
    Claim: bool,
) -> Result<()> {
    let Instance = &Attempt.Decision.Target.Instance;
    let Policy = Policy(Transaction, Instance).await?;
    if let Some(Until) = Cooldown(Transaction, &Scopes(Instance, Policy.as_ref()))
        .await?
        .filter(|Until| *Until > Timestamp)
    {
        return Err(
            Fault::New("Gateway.Cooldown", "Provider cooldown is active")
                .Param("UntilUnixMs", Until),
        );
    }
    let mut State = State(Transaction, &Instance.Id).await?;
    if Call.Spec.Intent.Purpose == GatewayPurpose::Probe {
        let Manual = Call.Spec.Intent.Consumer == crate::ManualProbeConsumer;
        let Conf = Policy
            .as_ref()
            .and_then(|Policy| Policy.Probe.as_ref())
            .filter(|Probe| Probe.Enabled);
        if Conf.is_none() && !Manual {
            return Err(Fault::New(
                "Gateway.ProbeDisabled",
                "Probing requires explicit instance configuration",
            ));
        }
        // Scheduled probes keep the configured interval; a manual probe only waits a short gap.
        let Interval = if Manual {
            crate::ManualProbeGapSeconds
        } else {
            Conf.expect("checked").IntervalSeconds
        };
        if State
            .Probe
            .as_deref()
            .is_some_and(|Id| Id != Attempt.AttemptId)
            || (State.Probe.as_deref() != Some(&Attempt.AttemptId)
                && State
                    .LastProbeAtMs
                    .is_some_and(|Last| Timestamp < Last.saturating_add(Interval * 1000)))
        {
            return Err(Fault::New(
                "Gateway.ProbeInterval",
                "Probe is already running or not due",
            ));
        }
        if Claim {
            State.Probe = Some(Attempt.AttemptId.clone());
            State.LastProbeAtMs = Some(Timestamp);
        }
    } else if Policy
        .as_ref()
        .and_then(|Policy| Policy.Circuit.as_ref())
        .is_some_and(|Circuit| Circuit.Enabled)
    {
        if State
            .Trial
            .as_deref()
            .is_some_and(|Id| Id != Attempt.AttemptId)
            || (State.Trial.as_deref() != Some(&Attempt.AttemptId)
                && State.OpenUntilMs.is_some_and(|Until| Until > Timestamp))
        {
            return Err(Fault::New(
                "Gateway.CircuitOpen",
                "Instance circuit is open or a trial is running",
            ));
        }
        if Claim && State.OpenUntilMs.is_some() {
            State.Trial = Some(Attempt.AttemptId.clone());
        }
    }
    if Claim {
        Save(Transaction, &Instance.Id, &State).await?;
    }
    Ok(())
}
pub(super) async fn Outcome(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    Succeeded: Option<bool>,
    Timestamp: u64,
) -> Result<()> {
    let Inserted = sqlx::query("INSERT OR IGNORE INTO GatewayHealthOutcomes(AttemptId) VALUES(?)")
        .bind(&Attempt.AttemptId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?
        .rows_affected();
    if Inserted == 0 {
        return Ok(());
    }
    let Call = CallTransaction(Transaction, &Attempt.CallId).await?;
    let Instance = &Attempt.Decision.Target.Instance;
    let Policy = Policy(Transaction, Instance).await?;
    let mut State = State(Transaction, &Instance.Id).await?;
    if Call.Spec.Intent.Purpose == GatewayPurpose::Probe {
        if State.Probe.as_deref() == Some(&Attempt.AttemptId) {
            State.Probe = None;
        }
        if let Some(Succeeded) = Succeeded {
            State.LastProbeOk = Some(Succeeded);
        }
    } else {
        State.Outcome(
            &Attempt.AttemptId,
            Succeeded,
            Timestamp,
            Policy.as_ref().and_then(|Policy| Policy.Circuit.as_ref()),
        );
    }
    Save(Transaction, &Instance.Id, &State).await
}
pub(super) async fn Failure(
    Store: &Store,
    Id: &str,
    Fact: &FailureRecord,
) -> Result<GatewayAttempt> {
    if Fact.ErrorCode.is_empty()
        || Fact.ErrorCode.len() > 128
        || Fact.AtUnixMs > ArmillaryServerPorts::Limits::ExactInteger
        || Fact.Evidence.RetryAfterMs.is_some_and(|RetryAfter| {
            RetryAfter > ArmillaryServerPorts::Limits::ExactInteger - Fact.AtUnixMs
        })
    {
        return Err(Invalid("Invalid driver failure evidence"));
    }
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
    let Body = Encode(Fact)?;
    let Old: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    if let Some(Old) = Old {
        if Old != Body {
            return Err(Fault::New(
                "Gateway.FailureConflict",
                "Failure evidence is immutable",
            ));
        }
        return Ok(Attempt);
    }
    let HasResponse: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if HasResponse {
        return Err(Fault::New(
            "Gateway.ResultConflict",
            "An accepted response cannot be replaced by driver failure",
        ));
    }
    if !matches!(
        Attempt.State,
        GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
    ) || Attempt
        .DispatchedAtUnixMs
        .is_none_or(|Sent| Fact.AtUnixMs < Sent)
    {
        return Err(Fault::New(
            "Gateway.State",
            "Attempt cannot accept driver failure",
        ));
    }

    sqlx::query("INSERT INTO GatewayFailures(AttemptId,Body) VALUES(?,?)")
        .bind(Id)
        .bind(Body)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    if let Some(Delay) = Fact.Evidence.RetryAfterMs {
        let Policy = Policy(&mut Transaction, &Attempt.Decision.Target.Instance).await?;
        let mut Keys = Scopes(&Attempt.Decision.Target.Instance, Policy.as_ref());
        // A policy edit while the request was in flight must not erase the
        // original upstream account's cooldown for its other credentials.
        if let Some(Reference) = &Attempt.Decision.InstancePolicy
            && let GatewayConfiguration::InstancePolicies(Frozen) =
                Gateway::Config(&mut Transaction, Kinds::InstancePolicies, Reference).await?
            && let Some(Group) = Frozen.Value.QuotaGroup
        {
            Keys.push(format!("account:{}", Group.Id));
        }
        Keys.sort();
        Keys.dedup();
        for Scope in Keys {
            sqlx::query("INSERT INTO GatewayCooldowns(Scope,UntilMs) VALUES(?,?) ON CONFLICT(Scope) DO UPDATE SET UntilMs=MAX(UntilMs,excluded.UntilMs)")
                .bind(Scope).bind((Fact.AtUnixMs + Delay) as i64).execute(&mut **Transaction).await.map_err(Database)?;
        }
    }
    // Failure evidence and provider cooldown survive derived accounting failure.
    Savepoint(&mut Transaction, "gatewayFailureAccounting").await?;
    let Derived = async {
        let Observed = Accounting::Observed(&mut Transaction, &Attempt.AttemptId).await?;
        Settlement::SettleTransaction(
            &mut Transaction,
            &FailureSettlement(&Attempt, Fact, Observed)?,
        )
        .await
    }
    .await;
    let Result = match EndSavepoint(&mut Transaction, "gatewayFailureAccounting", Derived).await? {
        Ok(Done) => Done,
        Err(Error) => {
            let mut Pending = Attempt.clone();
            Pending.ErrorCode = Some("Gateway.AccountingPending".into());
            SaveAttempt(&mut Transaction, &Pending).await?;
            sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
                .bind(Error.Code)
                .bind(Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            Pending
        }
    };
    Transaction.Commit().await.map_err(Database)?;
    Ok(Result)
}
pub(super) fn FailureSettlement(
    Attempt: &GatewayAttempt,
    Fact: &FailureRecord,
    Observed: Option<GatewayUsage>,
) -> Result<GatewaySettlement> {
    let Id = &Attempt.AttemptId;
    let Safe = Observed.is_none()
        && Fact.Evidence.Kind != FailureKind::Unknown
        && Attempt.StreamStartedAtUnixMs.is_none()
        && Fact.ErrorCode != "Run.Cancelled";
    let Usage = ArmillaryServerPorts::Gateway::Accounting::ObservedUsage(Observed);
    Ok(GatewaySettlement {
        OperationId: format!("failure:{}", Digest(Id.as_bytes())),
        AttemptId: Id.clone(),
        State: if Safe { "Settled" } else { "Uncertain" }.into(),
        DispatchEvidence: if !Safe {
            GatewayDispatchEvidence::MayHaveExecuted
        } else if Fact.Evidence.Kind == FailureKind::BeforeRequest {
            GatewayDispatchEvidence::NotSent
        } else {
            GatewayDispatchEvidence::ProviderRejected
        },
        Costs: if Safe {
            vec![]
        } else {
            ArmillaryServerPorts::Gateway::Accounting::AttemptEstimate(Attempt, &Usage)?
        },
        Usage,
        ResultDigest: None,
        ErrorCode: Some(Fact.ErrorCode.clone()),
        SettledAtUnixMs: Fact.AtUnixMs,
    })
}
