//! Read the intent, approval and result from one SQLite snapshot.
use super::*;

tokio::task_local! { static CurrentCommandActor: ExecutionActor; }

/// Attribute writes made by this command. Independent workers spawned by it
/// receive their own execution identity at their admission boundary.
pub async fn WithCommandActor<F: std::future::Future>(
    Actor: ExecutionActor,
    Command: F,
) -> F::Output {
    CurrentCommandActor.scope(Actor, Command).await
}
pub(crate) fn CommandActor() -> Option<ExecutionActor> {
    CurrentCommandActor.try_with(Clone::clone).ok()
}

/// Keep live grants bounded by admission even when another key of the same principal is wider.
pub(crate) async fn CurrentCaller(
    Tx: &mut Transaction<'_, Sqlite>,
    Record: &SqliteRow,
) -> Result<ArmillaryServerPorts::Principals::Caller> {
    use ArmillaryServerPorts::Principals::Caller;
    let Actor: Option<ExecutionActor> = Record
        .get::<Option<&str>, _>("Authority")
        .map(Decode)
        .transpose()?;
    let Operator = match Actor {
        Some(ExecutionActor::Operator(Operator)) => Operator,
        Some(ExecutionActor::LocalOwner(_)) => return Ok(Caller::LocalOwner),
        None if Record.get::<Option<&str>, _>("Owner").is_none() => return Ok(Caller::LocalOwner),
        _ => {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "The accepting credential cannot be established",
            ));
        }
    };
    let Admitted: PrincipalAccess = Decode(
        Record
            .get::<Option<&str>, _>("AdmittedAccess")
            .ok_or_else(Revoked)?,
    )?;
    Narrowed(Tx, Operator.PrincipalId, Operator.KeyId, &Admitted).await
}

fn Revoked() -> Fault {
    Fault::New(
        "Auth.ScopeMissing",
        "The accepting credential no longer permits dispatch",
    )
}

/// What was admitted, as far as the principal and its key still permit it.
async fn Narrowed(
    Tx: &mut Transaction<'_, Sqlite>,
    Principal: String,
    KeyId: Option<String>,
    Admitted: &PrincipalAccess,
) -> Result<ArmillaryServerPorts::Principals::Caller> {
    use ArmillaryServerPorts::Principals::{Caller, Intersect};
    let Current = sqlx::query("SELECT Access,Status FROM Principals WHERE Id=?")
        .bind(&Principal)
        .fetch_optional(&mut **Tx)
        .await
        .map_err(Database)?
        .ok_or_else(Revoked)?;
    if Current.get::<&str, _>("Status") != "Active" {
        return Err(Fault::New(
            "Auth.PrincipalDisabled",
            "The accepting principal is disabled",
        ));
    }
    let mut Access = Intersect(Admitted, &Decode(Current.get("Access"))?);
    if let Some(Key) = &KeyId {
        let Grant: String = sqlx::query_scalar("SELECT Access FROM PrincipalKeys WHERE KeyId=? AND PrincipalId=? AND RevokedAt IS NULL AND (ExpiresAt IS NULL OR julianday(ExpiresAt)>julianday('now'))")
            .bind(Key).bind(&Principal).fetch_optional(&mut **Tx).await.map_err(Database)?.ok_or_else(Revoked)?;
        Access = Intersect(&Access, &Decode(&Grant)?);
    }
    Ok(Caller::Principal {
        Id: Principal,
        KeyId,
        Access: Box::new(Access),
    })
}

pub(crate) async fn SessionAuthority(
    Tx: &mut Transaction<'_, Sqlite>,
    Record: &SqliteRow,
) -> Result<ArmillaryServerPorts::Principals::Caller> {
    use ArmillaryServerPorts::Principals::Resource;
    let Caller = CurrentCaller(Tx, Record).await?;
    if let Some(Binding) = SandboxSessions::ForDispatch(Tx, Record.get("SessionId")).await?
        && (Binding.PrincipalId != Caller.Owner() || !Caller.HasScope(&Scope::SandboxesUse))
    {
        return Err(Fault::New(
            "Sandbox.NotGranted",
            "Dispatch requires the original sandbox",
        ));
    }
    if matches!(Caller, ArmillaryServerPorts::Principals::Caller::LocalOwner) {
        return Ok(Caller);
    }
    if !Caller.HasScope(&Scope::SessionsWrite)
        || !Caller.Allows(Resource::Recipes, Record.get("Recipe"))
        || !Caller.Allows(Resource::Workspaces, Record.get("WorkspaceId"))
    {
        return Err(Fault::New(
            "Auth.ScopeMissing",
            "Session authority no longer permits dispatch",
        ));
    }
    Ok(Caller)
}

pub(crate) async fn RunCaller(
    Tx: &mut Transaction<'_, Sqlite>,
    Run: &str,
) -> Result<ArmillaryServerPorts::Principals::Caller> {
    let Row = sqlx::query("SELECT r.SessionId,r.Authority,r.AdmittedAccess,s.PrincipalId AS Owner,s.WorkspaceId,json_extract(r.Snapshot,'$.Recipe.Id') AS Recipe FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=?")
        .bind(Run).fetch_one(&mut **Tx).await.map_err(Database)?;
    SessionAuthority(Tx, &Row).await
}

pub(crate) async fn AgentCaller(
    Tx: &mut Transaction<'_, Sqlite>,
    Execution: &str,
) -> Result<ArmillaryServerPorts::Principals::Caller> {
    let Row = sqlx::query("SELECT e.SessionId,e.Authority,e.AdmittedAccess,s.PrincipalId AS Owner,s.WorkspaceId,json_extract(a.Snapshot,'$.Recipe.Id') AS Recipe FROM AgentExecutions e JOIN Agents a ON a.Id=e.AgentId JOIN Sessions s ON s.Id=e.SessionId WHERE e.Id=?")
        .bind(Execution).fetch_one(&mut **Tx).await.map_err(Database)?;
    SessionAuthority(Tx, &Row).await
}

impl Store {
    /// The caller of an open connection, with what its credential permits now.
    pub async fn CallerNow(
        &self,
        Caller: &ArmillaryServerPorts::Principals::Caller,
    ) -> Result<ArmillaryServerPorts::Principals::Caller> {
        use ArmillaryServerPorts::Principals::Caller as Known;
        let Known::Principal { Id, KeyId, Access } = Caller else {
            return Ok(Caller.clone());
        };
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        Narrowed(&mut Tx, Id.clone(), KeyId.clone(), Access).await
    }

    pub async fn RunDispatchCaller(
        &self,
        Run: &str,
    ) -> Result<ArmillaryServerPorts::Principals::Caller> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        RunCaller(&mut Tx, Run).await
    }

    pub async fn RunEffect(&self, Run: &str, CallId: &str) -> Result<RunEffectReceipt> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let Record = sqlx::query(
            "SELECT r.SessionId,r.Actor,r.Authority,s.WorkspaceId,l.AccountId,
             json_extract(r.Request,'$.Workflow') IS NOT NULL AS Submission,
             json_extract(r.Snapshot,'$.Recipe.Id') AS RecipeId,
             json_extract(r.Snapshot,'$.Recipe.Revision') AS Revision
             FROM Runs r JOIN Sessions s ON s.Id=r.SessionId
             JOIN RunBudgetLinks l ON l.RunId=r.Id WHERE r.Id=?",
        )
        .bind(Run)
        .fetch_optional(&mut *Tx)
        .await
        .map_err(Database)?
        .ok_or_else(|| Fault::New("Run.NotFound", "Run does not exist"))?;
        let Approval = sqlx::query("SELECT * FROM ExecutionApprovals WHERE OwnerKind='Run' AND RunId=? AND CallId=? ORDER BY rowid DESC LIMIT 1")
            .bind(Run)
            .bind(CallId)
            .fetch_optional(&mut *Tx)
            .await
            .map_err(Database)?
            .as_ref()
            .map(ApprovalRow)
            .transpose()?;
        let Row = sqlx::query(
            "SELECT c.Intent,c.Result,c.DispatchRunId,c.OutcomeUnknown,r.State AS DispatchState FROM Calls c
             LEFT JOIN Runs r ON r.Id=c.DispatchRunId WHERE c.RunId=? AND c.CallId=?",
        )
        .bind(Run)
        .bind(CallId)
        .fetch_optional(&mut *Tx)
        .await
        .map_err(Database)?;
        let (Call, Preview, Result, Attempts) = if let Some(Row) = Row {
            let Body: Value = Decode(Row.get("Intent"))?;
            let Preview = StoredPreview(&Body)?;
            let Call = Decode(Row.get("Intent"))?;
            let Result = Row
                .get::<Option<&str>, _>("Result")
                .map(Decode)
                .transpose()?;
            let Attempts = Row
                .get::<Option<String>, _>("DispatchRunId")
                .map(|RunId| {
                    let State = if Row.get::<bool, _>("OutcomeUnknown") {
                        EffectAttemptState::Uncertain
                    } else if Result.is_some() {
                        EffectAttemptState::Settled
                    } else if matches!(
                        Row.get::<Option<&str>, _>("DispatchState"),
                        Some("Running" | "Queued" | "AwaitingPermission")
                    ) {
                        EffectAttemptState::Dispatched
                    } else {
                        EffectAttemptState::Uncertain
                    };
                    RunEffectAttempt {
                        RunId,
                        CallId: CallId.into(),
                        State,
                    }
                })
                .into_iter()
                .collect();
            (Call, Preview, Result, Attempts)
        } else if let Some(Pending) = &Approval {
            (
                Pending.Call.clone(),
                Pending.Preview.clone(),
                None,
                Vec::new(),
            )
        } else {
            return Err(Fault::New(
                "Effect.NotFound",
                "No recorded effect for this call",
            ));
        };
        let Source: Option<ExecutionActor> = Record
            .get::<Option<&str>, _>("Authority")
            .map(Decode)
            .transpose()?;
        let (PrincipalId, KeyId) = match Source {
            Some(ExecutionActor::Operator(Operator)) => {
                (Some(Operator.PrincipalId), Operator.KeyId)
            }
            _ => (None, None),
        };
        let Actor = if Record.get::<bool, _>("Submission")
            && CallId == ArmillaryServerPorts::RunPolicy::WorkflowSubmission
        {
            Record
                .get::<Option<&str>, _>("Actor")
                .map(Decode)
                .transpose()?
        } else {
            Some(ExecutionActor::Run(RunActor {
                Kind: "Run".into(),
                RunId: Run.into(),
                CallId: CallId.into(),
            }))
        };
        Ok(RunEffectReceipt {
            SessionId: Record.get("SessionId"),
            RunId: Run.into(),
            AccountId: Record.get("AccountId"),
            Actor,
            Authority: ExecutionAuthorityRef {
                Recipe: VersionRef {
                    Id: Record.get("RecipeId"),
                    Revision: Record.get::<i64, _>("Revision") as u64,
                },
                WorkspaceId: Record.get("WorkspaceId"),
                PrincipalId,
                KeyId,
            },
            Call,
            Preview,
            Result,
            Attempts,
            Approval,
        })
    }
}
