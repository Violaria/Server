//! Session records, their consistent snapshot and their event log.
use super::*;

impl Store {
    pub async fn createSession(
        &self,
        key: &str,
        workspace: &str,
        snapshot: &SessionSnapshot,
        terms: &SessionTerms,
    ) -> Result<SessionView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        insertSession(&mut transaction, key, workspace, snapshot, terms).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.session(key).await
    }
    /// Whether a Session still holds work that needs a decision: an approval,
    /// or a Run, Job or Agent execution awaiting reconciliation.
    pub async fn sessionAwaitsDecision(&self, key: &str) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Runs WHERE SessionId=?1 AND State IN ('awaitingPermission','reconcileRequired'))
               OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=?1 AND State='reconcileRequired')
               OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=?1 AND State IN ('waitingApproval','reconcileRequired'))",
        )
        .bind(key)
        .fetch_one(&self.pool)
        .await
        .map_err(database)
    }
    pub async fn sessionExists(&self, key: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=?)")
            .bind(key)
            .fetch_one(&self.pool)
            .await
            .map_err(database)
    }
    pub async fn session(&self, key: &str) -> Result<SessionView> {
        let row = sqlx::query(concat!(
            "SELECT ",
            sessionColumns!(),
            " FROM Sessions WHERE Id=?"
        ))
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        self.sessionView(&row)
    }
    fn sessionView(&self, row: &SqliteRow) -> Result<SessionView> {
        let mut view = sessionRow(row)?;
        if let Some(place) = &mut view.folder {
            place.online = self.online(&place.folder.computerId);
        }
        Ok(view)
    }
    pub async fn sessions(&self) -> Result<Vec<SessionView>> {
        sqlx::query(concat!(
            "SELECT ",
            sessionColumns!(),
            " FROM Sessions ORDER BY CreatedAt,Id"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(|row| self.sessionView(row))
        .collect()
    }
    pub async fn sessionSnapshot(&self, key: &str) -> Result<SessionSnapshot> {
        let body: Option<String> = sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?;
        decode(&body.ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?)
    }
    pub async fn snapshot(&self, key: &str) -> Result<Value> {
        // One read transaction pins a consistent state/event prefix under WAL.
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let row = sqlx::query(concat!(
            "SELECT ",
            sessionColumns!(),
            ",Snapshot FROM Sessions WHERE Id=?"
        ))
        .bind(key)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(database)?
        .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        let session = self.sessionView(&row)?;
        let runs = sqlx::query(concat!(
            "SELECT ",
            runColumns!(),
            " FROM Runs WHERE SessionId=? ORDER BY CreatedAt,Id"
        ))
        .bind(key)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        let runs: Vec<_> = runs.iter().map(runRow).collect::<Result<_>>()?;
        let messages: Vec<String> =
            sqlx::query_scalar("SELECT Body FROM Messages WHERE SessionId=? ORDER BY Ordinal")
                .bind(key)
                .fetch_all(&mut *transaction)
                .await
                .map_err(database)?;
        let messages: Vec<Value> = messages
            .iter()
            .map(|encoded| decode(encoded))
            .collect::<Result<_>>()?;
        let approvals = sqlx::query(
            "SELECT Id,SessionId,RunId,Body,State,Decider,Hook FROM Approvals WHERE SessionId=? ORDER BY Id",
        )
        .bind(key)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        let mut approvals: Vec<_> = approvals.iter().map(approvalRow).collect::<Result<_>>()?;
        let rows = sqlx::query("SELECT Id,SessionId,RunId,Body,State,Decider,Hook,JobId,StepPath,Attempt FROM WorkflowApprovals WHERE SessionId=? ORDER BY Id")
            .bind(key)
            .fetch_all(&mut *transaction)
            .await
            .map_err(database)?;
        approvals.extend(
            rows.iter()
                .map(Activities::approvalRow)
                .collect::<Result<Vec<_>>>()?,
        );
        let config: Value = decode(row.get("Snapshot"))?;
        let jobs =
            sqlx::query("SELECT Id,SessionId,RunId,CallId,Kind,State,CreatedAt,UpdatedAt,OutputCursor,OutputTruncated,CancelRequested,Admission FROM Jobs WHERE SessionId=? ORDER BY Ordinal DESC LIMIT 100")
                .bind(key)
                .fetch_all(&mut *transaction)
                .await
                .map_err(database)?;
        let jobs: Vec<_> = jobs.iter().map(Jobs::summary).collect::<Result<_>>()?;
        let measurement: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT measured.Payload, (SELECT composition.Payload FROM Events composition
                WHERE composition.SessionId=measured.SessionId AND composition.Kind=?2
                  AND composition.Sequence<measured.Sequence
                  AND json_extract(composition.Payload,'$.requestId')=json_extract(measured.Payload,'$.requestId')
                ORDER BY composition.Sequence DESC LIMIT 1)
             FROM Events measured WHERE measured.SessionId=?1 AND measured.Kind='extension.context.measured'
             ORDER BY measured.Sequence DESC LIMIT 1",
        )
        .bind(key)
        .bind(ArmillaryCore::Context::INPUT_COMPOSITION_EVENT)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(database)?;
        let memory: Option<String> = sqlx::query_scalar("SELECT Payload FROM Events WHERE SessionId=? AND Kind='extension.memory.loaded' ORDER BY Sequence DESC LIMIT 1").bind(key).fetch_optional(&mut *transaction).await.map_err(database)?;
        let sourceContext: Option<String> = sqlx::query_scalar("SELECT json_extract(Snapshot,'$.sourceMemoryContext') FROM Runs WHERE SessionId=? AND json_type(Snapshot,'$.sourceMemoryContext')='object' ORDER BY rowid DESC LIMIT 1")
            .bind(key).fetch_optional(&mut *transaction).await.map_err(database)?;
        let compaction = Compaction::latest(&mut transaction, key).await?;
        let automatic = AutomaticCompaction::status(&mut transaction, key).await?;
        let settings = crate::StoredSessionSettings::settingsTransaction(&mut transaction, key).await?;
        let taskMemo = crate::StoredTaskMemos::latest(&mut transaction, key).await?;
        transaction.commit().await.map_err(database)?;
        let mut value = json!({"cursor":session.cursor,"session":session,"runs":runs,"messages":messages,"approvals":approvals,"configSnapshot":config,"settings":settings});
        if let Some(memory) = memory {
            value["memoryContext"] = decode::<Value>(&memory)?;
        }
        if let Some(context) = sourceContext {
            value["sourceMemoryContext"] = decode::<Value>(&context)?;
        }
        if let Some(state) = automatic {
            value["automaticCompaction"] = json!(state);
        }
        if let Some(memo) = taskMemo {
            value["taskMemo"] = json!(memo);
        }
        if let Some((checkpoint, _)) = compaction {
            value["compaction"] = json!(checkpoint);
        }
        if !jobs.is_empty() {
            value["jobs"] = json!(jobs);
        }
        if let Some((measurement, composition)) = measurement {
            value["contextMeasurement"] = decode::<Value>(&measurement)?;
            if let Some(composition) = composition {
                value["contextInputComposition"] =
                    json!(decode::<ContextInputComposition>(&composition)?);
            }
        }
        Ok(value)
    }
    pub async fn setSessionState(&self, key: &str, state: SessionState) -> Result<SessionView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(key)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        let current =
            current.ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        let next = wire(&state)?;
        let allowed = current == next
            || match current.as_str() {
                "active" => ["pausing", "paused", "closing"].contains(&next.as_str()),
                "pausing" => ["paused", "active", "closing"].contains(&next.as_str()),
                "paused" => ["active", "closing"].contains(&next.as_str()),
                "closing" => next == "closed",
                _ => false,
            };
        if !allowed {
            return Err(Fault::new(
                "session.invalidTransition",
                "Session state transition is not allowed",
            )
            .param("state", current));
        }
        if next == "closing" || next == "closed" {
            Crons::closeCronsTransaction(&mut transaction, key).await?;
            Inputs::withdrawPendingTransaction(&mut transaction, key).await?;
        }
        if current != next {
            sqlx::query("UPDATE Sessions SET State=? WHERE Id=?")
                .bind(&next)
                .bind(key)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            eventTransaction(
                &mut transaction,
                key,
                None,
                None,
                "session.state",
                json!({"state":next}),
            )
            .await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.session(key).await
    }
    pub async fn events(&self, session: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        let row = sqlx::query("SELECT Seq,RetainedAfter FROM Sessions WHERE Id=?")
            .bind(session)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        if after < row.get::<i64, _>("RetainedAfter") as u64 {
            return Err(Fault::new(
                "events.resetRequired",
                "Event cursor has expired; fetch a new snapshot",
            ));
        }
        if after > row.get::<i64, _>("Seq") as u64 {
            return Err(Fault::new(
                "events.invalidCursor",
                "Event cursor is ahead of the Session",
            ));
        }
        let rows = sqlx::query(
            "SELECT SessionId,Sequence,RunId,CallId,Kind,Payload,Actor FROM Events WHERE SessionId=? AND Sequence>? ORDER BY Sequence LIMIT ?",
        )
        .bind(session)
        .bind(i64::try_from(after).map_err(database)?)
        .bind(limit.min(LimitEventPage as u32))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        rows.iter().map(eventRow).collect()
    }
    pub async fn pruneEvents(&self, session: &str, through: u64) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let seq: i64 = sqlx::query_scalar("SELECT Seq FROM Sessions WHERE Id=?")
            .bind(session)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if through > seq as u64 {
            return Err(Fault::new(
                "events.invalidCursor",
                "Cannot prune beyond current cursor",
            ));
        }
        sqlx::query("DELETE FROM Events WHERE SessionId=? AND Sequence<=?")
            .bind(session)
            .bind(through as i64)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        sqlx::query("UPDATE Sessions SET RetainedAfter=MAX(RetainedAfter,?) WHERE Id=?")
            .bind(through as i64)
            .bind(session)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
pub(crate) fn sessionRow(row: &SqliteRow) -> Result<SessionView> {
    Ok(SessionView {
        archived: Some(row.get("Archived")),
        anonymous: row
            .try_get::<bool, _>("Anonymous")
            .ok()
            .filter(|anonymous| *anonymous),
        id: row.get("Id"),
        state: decode(&encode(&row.get::<String, _>("State"))?)?,
        recipe: VersionRef {
            id: row.try_get("RecipeId").map_err(database)?,
            revision: u64::try_from(row.try_get::<i64, _>("RecipeRevision").map_err(database)?)
                .map_err(database)?,
        },
        workspaceId: row.get("WorkspaceId"),
        createdAt: row.get("CreatedAt"),
        cursor: row.get::<i64, _>("Seq").to_string(),
        lifetime: decode(&encode(&row.get::<String, _>("Lifetime"))?)?,
        activity: decode(&encode(&row.get::<String, _>("Activity"))?)?,
        model: row
            .get::<Option<String>, _>("Model")
            .map(|text| decode(&text))
            .transpose()?,
        controls: row
            .get::<Option<String>, _>("Controls")
            .map(|text| decode(&text))
            .transpose()?,
        name: row.get("Name"),
        tags: row
            .get::<Option<String>, _>("Tags")
            .map(|text| decode(&text))
            .transpose()?,
        folder: row
            .get::<Option<String>, _>("Folder")
            .map(|text| decode(&text))
            .transpose()?,
        worktree: row
            .get::<Option<String>, _>("Worktree")
            .map(|text| decode(&text))
            .transpose()?,
        approvalMode: Some(
            row.try_get::<Option<String>, _>("ApprovalMode")
                .ok()
                .flatten()
                .map(|text| decode(&text))
                .transpose()?
                .unwrap_or_else(crate::ApprovalModes::askMode),
        ),
    })
}
pub(crate) fn eventRow(row: &SqliteRow) -> Result<Event> {
    let sequence = row.get::<i64, _>("Sequence").to_string();
    let session: String = row.get("SessionId");
    Ok(Event {
        actor: row
            .get::<Option<&str>, _>("Actor")
            .map(decode)
            .transpose()?,
        protocolVersion: ProtocolVersion::V2Dot0,
        eventId: format!("{session}:{sequence}"),
        sessionId: session,
        runId: row.get("RunId"),
        callId: row.get("CallId"),
        sequence,
        r#type: row.get("Kind"),
        payload: decode(row.get("Payload"))?,
    })
}

/// What a Session is created with besides its frozen configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionTerms {
    pub lifetime: SessionLifetime,
    /// The Route a client chose as the primary model.
    pub model: Option<VersionRef>,
    /// Control values stated at creation.
    pub controls: Option<ArmillaryCore::ModelControls::ControlValues>,
    /// The principal that created the Session; absent for the local owner.
    pub principalId: Option<String>,
    /// The worktree the Session takes as its directory.
    pub worktreeId: Option<String>,
    /// The Session is hidden from lists and deleted when it closes.
    pub anonymous: bool,
}
impl SessionTerms {
    /// A Session that stays open until closed, with the Recipe's own model.
    pub fn persistent() -> Self {
        Self {
            lifetime: SessionLifetime::Persistent,
            model: None,
            controls: None,
            principalId: None,
            worktreeId: None,
            anonymous: false,
        }
    }
}

/// Records a new active Session and its state event inside the caller's
/// write transaction.
pub(crate) async fn insertSession(
    transaction: &mut Transaction<'_, Sqlite>,
    key: &str,
    workspace: &str,
    snapshot: &SessionSnapshot,
    terms: &SessionTerms,
) -> Result<()> {
    if let Some(worktree) = &terms.worktreeId {
        crate::Worktrees::takeWorktree(transaction, worktree, workspace).await?;
    }
    sqlx::query("INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot,Lifetime,Model,Controls,PrincipalId,WorktreeId,Anonymous) VALUES(?,'active',?,?,?,?,?,?,?,?)")
        .bind(key)
        .bind(workspace)
        .bind(encode(snapshot)?)
        .bind(wire(&terms.lifetime)?)
        .bind(terms.model.as_ref().map(encode).transpose()?)
        .bind(terms.controls.as_ref().map(encode).transpose()?)
        .bind(&terms.principalId)
        .bind(&terms.worktreeId)
        .bind(terms.anonymous)
        .execute(&mut **transaction)
        .await
        .map_err(crate::Worktrees::holderFault)?;
    eventTransaction(
        transaction,
        key,
        None,
        None,
        "session.state",
        json!({"state":"active"}),
    )
    .await
}
