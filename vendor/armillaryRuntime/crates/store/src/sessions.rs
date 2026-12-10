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
            "SELECT EXISTS(SELECT 1 FROM runs WHERE sessionId=?1 AND state IN ('awaitingPermission','reconcileRequired'))
               OR EXISTS(SELECT 1 FROM jobs WHERE sessionId=?1 AND state='reconcileRequired')
               OR EXISTS(SELECT 1 FROM agentExecutions WHERE sessionId=?1 AND state IN ('waitingApproval','reconcileRequired'))",
        )
        .bind(key)
        .fetch_one(&self.pool)
        .await
        .map_err(database)
    }
    pub async fn sessionExists(&self, key: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?)")
            .bind(key)
            .fetch_one(&self.pool)
            .await
            .map_err(database)
    }
    pub async fn session(&self, key: &str) -> Result<SessionView> {
        let row = sqlx::query(concat!(
            "SELECT ",
            sessionColumns!(),
            " FROM sessions WHERE id=?"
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
            " FROM sessions ORDER BY createdAt,id"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(|row| self.sessionView(row))
        .collect()
    }
    pub async fn sessionSnapshot(&self, key: &str) -> Result<SessionSnapshot> {
        let body: Option<String> = sqlx::query_scalar("SELECT snapshot FROM sessions WHERE id=?")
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
            ",snapshot FROM sessions WHERE id=?"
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
            " FROM runs WHERE sessionId=? ORDER BY createdAt,id"
        ))
        .bind(key)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        let runs: Vec<_> = runs.iter().map(runRow).collect::<Result<_>>()?;
        let messages: Vec<String> =
            sqlx::query_scalar("SELECT body FROM messages WHERE sessionId=? ORDER BY ordinal")
                .bind(key)
                .fetch_all(&mut *transaction)
                .await
                .map_err(database)?;
        let messages: Vec<Value> = messages
            .iter()
            .map(|encoded| decode(encoded))
            .collect::<Result<_>>()?;
        let approvals = sqlx::query(
            "SELECT id,sessionId,runId,body,state,decider,hook FROM approvals WHERE sessionId=? ORDER BY id",
        )
        .bind(key)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        let mut approvals: Vec<_> = approvals.iter().map(approvalRow).collect::<Result<_>>()?;
        let rows = sqlx::query("SELECT id,sessionId,runId,body,state,decider,hook,jobId,stepPath,attempt FROM workflowApprovals WHERE sessionId=? ORDER BY id")
            .bind(key)
            .fetch_all(&mut *transaction)
            .await
            .map_err(database)?;
        approvals.extend(
            rows.iter()
                .map(activities::approvalRow)
                .collect::<Result<Vec<_>>>()?,
        );
        let config: Value = decode(row.get("snapshot"))?;
        let jobs =
            sqlx::query("SELECT id,sessionId,runId,callId,kind,state,createdAt,updatedAt,outputCursor,outputTruncated,cancelRequested,admission FROM jobs WHERE sessionId=? ORDER BY ordinal DESC LIMIT 100")
                .bind(key)
                .fetch_all(&mut *transaction)
                .await
                .map_err(database)?;
        let jobs: Vec<_> = jobs.iter().map(jobs::summary).collect::<Result<_>>()?;
        let measurement: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT measured.payload, (SELECT composition.payload FROM events composition
                WHERE composition.sessionId=measured.sessionId AND composition.kind=?2
                  AND composition.sequence<measured.sequence
                  AND json_extract(composition.payload,'$.requestId')=json_extract(measured.payload,'$.requestId')
                ORDER BY composition.sequence DESC LIMIT 1)
             FROM events measured WHERE measured.sessionId=?1 AND measured.kind='extension.context.measured'
             ORDER BY measured.sequence DESC LIMIT 1",
        )
        .bind(key)
        .bind(armillaryCore::context::INPUT_COMPOSITION_EVENT)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(database)?;
        let memory: Option<String> = sqlx::query_scalar("SELECT payload FROM events WHERE sessionId=? AND kind='extension.memory.loaded' ORDER BY sequence DESC LIMIT 1").bind(key).fetch_optional(&mut *transaction).await.map_err(database)?;
        let sourceContext: Option<String> = sqlx::query_scalar("SELECT json_extract(snapshot,'$.sourceMemoryContext') FROM runs WHERE sessionId=? AND json_type(snapshot,'$.sourceMemoryContext')='object' ORDER BY rowid DESC LIMIT 1")
            .bind(key).fetch_optional(&mut *transaction).await.map_err(database)?;
        let compaction = compaction::latest(&mut transaction, key).await?;
        let automatic = automaticCompaction::status(&mut transaction, key).await?;
        let settings = crate::sessionSettings::settingsTransaction(&mut transaction, key).await?;
        let taskMemo = crate::taskMemo::latest(&mut transaction, key).await?;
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
        let current: Option<String> = sqlx::query_scalar("SELECT state FROM sessions WHERE id=?")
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
            crons::closeCronsTransaction(&mut transaction, key).await?;
            inputs::withdrawPendingTransaction(&mut transaction, key).await?;
        }
        if current != next {
            sqlx::query("UPDATE sessions SET state=? WHERE id=?")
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
        let row = sqlx::query("SELECT seq,retainedAfter FROM sessions WHERE id=?")
            .bind(session)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        if after < row.get::<i64, _>("retainedAfter") as u64 {
            return Err(Fault::new(
                "events.resetRequired",
                "Event cursor has expired; fetch a new snapshot",
            ));
        }
        if after > row.get::<i64, _>("seq") as u64 {
            return Err(Fault::new(
                "events.invalidCursor",
                "Event cursor is ahead of the Session",
            ));
        }
        let rows = sqlx::query(
            "SELECT sessionId,sequence,runId,callId,kind,payload,actor FROM events WHERE sessionId=? AND sequence>? ORDER BY sequence LIMIT ?",
        )
        .bind(session)
        .bind(i64::try_from(after).map_err(database)?)
        .bind(limit.min(LIMIT_EVENT_PAGE as u32))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        rows.iter().map(eventRow).collect()
    }
    pub async fn pruneEvents(&self, session: &str, through: u64) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let seq: i64 = sqlx::query_scalar("SELECT seq FROM sessions WHERE id=?")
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
        sqlx::query("DELETE FROM events WHERE sessionId=? AND sequence<=?")
            .bind(session)
            .bind(through as i64)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        sqlx::query("UPDATE sessions SET retainedAfter=MAX(retainedAfter,?) WHERE id=?")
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
        archived: Some(row.get("archived")),
        anonymous: row
            .try_get::<bool, _>("anonymous")
            .ok()
            .filter(|anonymous| *anonymous),
        id: row.get("id"),
        state: decode(&encode(&row.get::<String, _>("state"))?)?,
        recipe: VersionRef {
            id: row.try_get("recipeId").map_err(database)?,
            revision: u64::try_from(row.try_get::<i64, _>("recipeRevision").map_err(database)?)
                .map_err(database)?,
        },
        workspaceId: row.get("workspaceId"),
        createdAt: row.get("createdAt"),
        cursor: row.get::<i64, _>("seq").to_string(),
        lifetime: decode(&encode(&row.get::<String, _>("lifetime"))?)?,
        activity: decode(&encode(&row.get::<String, _>("activity"))?)?,
        model: row
            .get::<Option<String>, _>("model")
            .map(|text| decode(&text))
            .transpose()?,
        controls: row
            .get::<Option<String>, _>("controls")
            .map(|text| decode(&text))
            .transpose()?,
        name: row.get("name"),
        tags: row
            .get::<Option<String>, _>("tags")
            .map(|text| decode(&text))
            .transpose()?,
        folder: row
            .get::<Option<String>, _>("folder")
            .map(|text| decode(&text))
            .transpose()?,
        worktree: row
            .get::<Option<String>, _>("worktree")
            .map(|text| decode(&text))
            .transpose()?,
        approvalMode: Some(
            row.try_get::<Option<String>, _>("approvalMode")
                .ok()
                .flatten()
                .map(|text| decode(&text))
                .transpose()?
                .unwrap_or_else(crate::approvalModes::askMode),
        ),
    })
}
pub(crate) fn eventRow(row: &SqliteRow) -> Result<Event> {
    let sequence = row.get::<i64, _>("sequence").to_string();
    let session: String = row.get("sessionId");
    Ok(Event {
        actor: row
            .get::<Option<&str>, _>("actor")
            .map(decode)
            .transpose()?,
        protocolVersion: ProtocolVersion::V2Dot0,
        eventId: format!("{session}:{sequence}"),
        sessionId: session,
        runId: row.get("runId"),
        callId: row.get("callId"),
        sequence,
        r#type: row.get("kind"),
        payload: decode(row.get("payload"))?,
    })
}

/// What a Session is created with besides its frozen configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionTerms {
    pub lifetime: SessionLifetime,
    /// The Route a client chose as the primary model.
    pub model: Option<VersionRef>,
    /// Control values stated at creation.
    pub controls: Option<armillaryCore::modelControls::ControlValues>,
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
        crate::worktrees::takeWorktree(transaction, worktree, workspace).await?;
    }
    sqlx::query("INSERT INTO sessions(id,state,workspaceId,snapshot,lifetime,model,controls,principalId,worktreeId,anonymous) VALUES(?,'active',?,?,?,?,?,?,?,?)")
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
        .map_err(crate::worktrees::holderFault)?;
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
