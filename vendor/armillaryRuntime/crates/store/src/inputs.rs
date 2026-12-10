use super::*;

fn inputRow(row: &SqliteRow) -> Result<SessionInput> {
    Ok(SessionInput {
        actor: row
            .get::<Option<&str>, _>("actor")
            .map(decode)
            .transpose()?,
        id: row.get("id"),
        sessionId: row.get("sessionId"),
        request: decode(&row.get::<String, _>("request"))?,
        state: decode(&format!("\"{}\"", row.get::<String, _>("state")))?,
        createdAt: row.get("createdAt"),
        source: row
            .get::<Option<String>, _>("source")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        runId: row.get("runId"),
        messageId: row.get("messageId"),
    })
}
impl Store {
    pub async fn input(&self, session: &str, id: &str) -> Result<SessionInput> {
        let row = sqlx::query("SELECT * FROM sessionInputs WHERE sessionId=? AND id=?")
            .bind(session)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("input.notFound", "Input does not exist in this Session"))?;
        inputRow(&row)
    }
    pub async fn inputs(&self, session: &str) -> Result<SessionInputList> {
        let view = self.session(session).await?;
        let pending = sqlx::query(
            "SELECT * FROM sessionInputs WHERE sessionId=? AND state='pending' ORDER BY ordinal",
        )
        .bind(session)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(inputRow)
        .collect::<Result<Vec<_>>>()?;
        let recent = sqlx::query("SELECT * FROM sessionInputs WHERE sessionId=? AND state!='pending' ORDER BY ordinal DESC LIMIT 50")
            .bind(session).fetch_all(&self.pool).await.map_err(database)?.iter().map(inputRow).collect::<Result<Vec<_>>>()?;
        let blockedReason = if matches!(view.state, SessionState::Paused | SessionState::Pausing) {
            Some("session.paused".into())
        } else {
            sqlx::query_scalar("SELECT reason FROM inputQueueBlocks WHERE sessionId=?")
                .bind(session)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?
        };
        Ok(SessionInputList {
            pending,
            recent,
            blockedReason,
        })
    }
    pub async fn lookupInput(
        &self,
        session: &str,
        key: &str,
        request: &SessionInputRequest,
    ) -> Result<Option<SessionInput>> {
        crate::requireIdempotencyKey(key)?;
        let row = sqlx::query("SELECT * FROM sessionInputs WHERE sessionId=? AND idemKey=?")
            .bind(session)
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?;
        row.map(|row| {
            let item = inputRow(&row)?;
            if &item.request != request {
                return Err(Fault::new(
                    "idempotency.conflict",
                    "Input key was used with a different request",
                ));
            }
            Ok(item)
        })
        .transpose()
    }
    pub async fn enqueueInput(
        &self,
        session: &str,
        key: &str,
        request: &SessionInputRequest,
    ) -> Result<SessionInput> {
        self.enqueueInputWithSnapshot(session, key, request, None, None)
            .await
    }
    pub async fn enqueueInputWithSnapshot(
        &self,
        session: &str,
        key: &str,
        request: &SessionInputRequest,
        current: Option<&SessionSnapshot>,
        caller: Option<&armillaryCore::principals::Caller>,
    ) -> Result<SessionInput> {
        validate(
            "SessionInputRequest",
            &serde_json::to_value(request).map_err(database)?,
        )
        .map_err(|error| Fault::new("request.invalid", error))?;
        if request.input.trim().is_empty()
            || request.input.len() > crate::limits::SESSION_INPUT_BYTES
        {
            return Err(Fault::new(
                "input.invalid",
                format!(
                    "Input must be nonblank and at most {} UTF-8 bytes",
                    crate::limits::SESSION_INPUT_BYTES
                ),
            ));
        }
        let guard = self.write.lock().await;
        if let Some(item) = self.lookupInput(session, key, request).await? {
            return Ok(item);
        }
        let pinned;
        let snapshot = match current {
            Some(snapshot) => snapshot,
            None => {
                pinned = self.sessionSnapshot(session).await?;
                &pinned
            }
        };
        armillaryCore::skills::selected(
            snapshot,
            &request.input,
            request.skill.as_ref(),
            session,
            false,
        )?;
        let mut transaction = guard.begin(&self.pool).await.map_err(database)?;
        let state: Option<String> = sqlx::query_scalar("SELECT state FROM sessions WHERE id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        match state.as_deref() {
            None => return Err(Fault::new("session.notFound", "Session does not exist")),
            Some("active" | "paused" | "pausing") => (),
            _ => {
                return Err(Fault::new(
                    "session.notActive",
                    "Session is closing or closed",
                ));
            }
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sessionInputs WHERE sessionId=? AND state='pending'",
        )
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if count >= crate::limits::SESSION_PENDING_INPUTS {
            return Err(capacity());
        }
        // Attachments are checked when queued so a foreign or unsupported artifact fails now, not at dispatch.
        crate::artifacts::attachmentBlocks(&mut transaction, session, request.attachments.as_ref())
            .await?;
        let id = id();
        sqlx::query("INSERT INTO sessionInputs(id,sessionId,idemKey,request,state,actor,authority,admittedAccess) VALUES(?,?,?,?,'pending',?5,?5,?6)")
            .bind(&id).bind(session).bind(key).bind(encode(request)?).bind(caller.map(|c| encode(&c.actor())).transpose()?).bind(caller.and_then(|c| c.access()).map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.accepted",
            json!({"inputId":id,"priority":request.priority}),
        )
        .await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.input(session, &id).await
    }
    pub async fn withdrawInput(&self, session: &str, id: &str) -> Result<SessionInput> {
        let guard = self.write.lock().await;
        let item = self.input(session, id).await?;
        if item.source.is_some() {
            return Err(Fault::new(
                "input.notEditable",
                "Producer notification cannot be restored as a human draft",
            ));
        }
        if item.state == InputState::Consumed {
            return Err(
                Fault::new("input.consumedConflict", "Input already belongs to a Run")
                    .param("input", serde_json::to_value(item).map_err(database)?),
            );
        }
        if item.state == InputState::Withdrawn {
            return Ok(item);
        }
        let mut transaction = guard.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE sessionInputs SET state='withdrawn' WHERE id=?")
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.state",
            json!({"inputId":id,"state":"withdrawn"}),
        )
        .await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.input(session, id).await
    }
    pub async fn enqueueJobNotice(
        &self,
        session: &str,
        job: &str,
        now: u64,
        caller: &armillaryCore::principals::Caller,
    ) -> Result<SessionInput> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT j.state,j.updatedAt,s.state AS sessionState FROM jobs j JOIN sessions s ON s.id=j.sessionId WHERE j.sessionId=? AND j.id=?")
            .bind(session).bind(job).fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(|| Fault::new("job.notFound", "Job does not exist in this Session"))?;
        let state: String = row.get("state");
        if !matches!(
            state.as_str(),
            "completed" | "failed" | "interrupted" | "cancelled"
        ) {
            return Err(Fault::new(
                "job.state",
                "An unsettled Job cannot be added as a notification",
            ));
        }
        let key = format!(
            "job-notice:{}",
            armillaryCore::digest(
                &armillaryCore::stableJson::toVec(&json!([
                    job,
                    state,
                    row.get::<String, _>("updatedAt")
                ]))
                .expect("JSON"),
            )
        );
        let existing = sqlx::query("SELECT * FROM sessionInputs WHERE sessionId=? AND idemKey=?")
            .bind(session)
            .bind(&key)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        if let Some(existing) = existing {
            return inputRow(&existing);
        }
        if !matches!(
            row.get::<&str, _>("sessionState"),
            "active" | "paused" | "pausing"
        ) {
            return Err(Fault::new(
                "session.notActive",
                "Session is closing or closed",
            ));
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sessionInputs WHERE sessionId=? AND state='pending'",
        )
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if count >= crate::limits::SESSION_PENDING_INPUTS {
            return Err(capacity());
        }
        let identifier = id();
        let request = SessionInputRequest {
            input: format!("Job {job} reached the {state} state."),
            skill: None,
            attachments: None,
            priority: InputPriority::Later,
            compactionWindow: None,
            whenOnline: None,
        };
        let source = InputSource {
            kind: "jobNotice".into(),
            taskId: job.into(),
            nominalUnixMs: now,
        };
        sqlx::query("INSERT INTO sessionInputs(id,sessionId,idemKey,request,state,source,actor,authority,admittedAccess) VALUES(?,?,?,?,'pending',?5,?6,?6,?7)")
            .bind(&identifier).bind(session).bind(&key).bind(encode(&request)?).bind(encode(&source)?).bind(encode(&caller.actor())?).bind(caller.access().map(encode).transpose()?)
            .execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.accepted",
            json!({"inputId":identifier,"priority":"later","source":source}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        self.input(session, &identifier).await
    }
    /// Keep input ordering while batching only submissions with identical credential and grant ceilings.
    pub async fn nextInputBatch(
        &self,
        session: &str,
    ) -> Result<Option<(armillaryCore::principals::Caller, Vec<SessionInput>)>> {
        let mut tx = self.pool.begin().await.map_err(database)?;
        let rows = sqlx::query("SELECT i.*,s.principalId AS owner,s.workspaceId,json_extract(s.snapshot,'$.recipe.id') AS recipe FROM sessionInputs i JOIN sessions s ON s.id=i.sessionId WHERE i.sessionId=? AND i.state='pending' ORDER BY i.ordinal")
            .bind(session).fetch_all(&mut *tx).await.map_err(database)?;
        let Some(first) = rows.first() else {
            return Ok(None);
        };
        let caller = crate::runEffects::sessionAuthority(&mut tx, first).await?;
        let same = |row: &SqliteRow| {
            ["authority", "admittedAccess"]
                .iter()
                .all(|col| row.get::<Option<&str>, _>(*col) == first.get::<Option<&str>, _>(*col))
        };
        let items = rows
            .iter()
            .take_while(|row| same(row))
            .map(inputRow)
            .collect::<Result<Vec<_>>>()?;
        Ok(Some((caller, items)))
    }
    pub async fn inputSessions(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT s.id FROM sessions s WHERE s.state='active' AND EXISTS(SELECT 1 FROM sessionInputs i WHERE i.sessionId=s.id AND i.state='pending') AND NOT EXISTS(SELECT 1 FROM inputQueueBlocks b WHERE b.sessionId=s.id) ORDER BY s.rowid")
            .fetch_all(&self.pool).await.map_err(database)
    }
    pub async fn blockInputs(&self, session: &str, reason: Option<&str>) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let prior: Option<String> =
            sqlx::query_scalar("SELECT reason FROM inputQueueBlocks WHERE sessionId=?")
                .bind(session)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if prior.as_deref() == reason {
            return Ok(());
        }
        if let Some(reason) = reason {
            sqlx::query("INSERT INTO inputQueueBlocks(sessionId,reason) VALUES(?,?) ON CONFLICT(sessionId) DO UPDATE SET reason=excluded.reason").bind(session).bind(reason).execute(&mut **transaction).await.map_err(database)?;
        } else {
            sqlx::query("DELETE FROM inputQueueBlocks WHERE sessionId=?")
                .bind(session)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.blocked",
            json!({"reason":reason}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub(crate) async fn recoverInputs(&self) -> Result<()> {
        let sessions:Vec<String> = sqlx::query_scalar("SELECT s.id FROM sessions s WHERE s.state='active' AND EXISTS(SELECT 1 FROM sessionInputs i WHERE i.sessionId=s.id AND i.state='pending' AND json_extract(i.request,'$.whenOnline') IS NOT 1)")
            .fetch_all(&self.pool).await.map_err(database)?;
        for session in sessions {
            self.setSessionState(&session, SessionState::Paused).await?;
        }
        Ok(())
    }
    /// Whether the computer of a Session's folder is offline.
    pub async fn computerAway(&self, session: &str) -> Result<bool> {
        let computer: Option<String> = sqlx::query_scalar(
            "SELECT f.computerId FROM folders f JOIN sessions s ON s.workspaceId=f.id WHERE s.id=?",
        )
        .bind(session)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?;
        Ok(computer.is_some_and(|computer| !self.online(&computer)))
    }
    pub async fn acceptInputBatch(
        &self,
        session: &str,
        items: &[SessionInput],
    ) -> Result<(RunView, bool)> {
        let first = items
            .first()
            .ok_or_else(|| Fault::new("input.empty", "Input batch is empty"))?;
        self.acceptRunSelected(
            session,
            &format!("queue:{}", first.id),
            &RunRequest {
                controls: None,
                compaction: None,
                compactionWindow: first.request.compactionWindow.clone(),
                skill: first.request.skill.clone(),
                input: first.request.input.clone(),
                attachments: first.request.attachments.clone(),
                attemptOf: None,
                workflow: None,
            },
            RunAdmission {
                inputs: Some(items),
                ..RunAdmission::default()
            },
        )
        .await
    }
}

pub(super) async fn consumeInputTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    item: &SessionInput,
) -> Result<()> {
    let changed=sqlx::query("UPDATE sessionInputs SET state='consumed',runId=? WHERE id=? AND sessionId=? AND state='pending'")
        .bind(run).bind(&item.id).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if changed != 1 {
        return Err(Fault::new(
            "input.changedConflict",
            "Input batch changed before admission",
        ));
    }
    let mut message = textMessage("user", &item.request.input);
    message.blocks.extend(
        crate::artifacts::attachmentBlocks(transaction, session, item.request.attachments.as_ref())
            .await?,
    );
    let frozen: String = sqlx::query_scalar("SELECT snapshot FROM sessions WHERE id=?")
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
    message.skill = armillaryCore::skills::selected(
        &decode(&frozen)?,
        &item.request.input,
        item.request.skill.as_ref(),
        session,
        item.source.is_some(),
    )?;
    message.id = item.id.clone();
    message.source = item.source.clone();
    messageTransaction(transaction, session, run, &message).await?;
    sqlx::query("UPDATE sessionInputs SET messageId=? WHERE id=?")
        .bind(&message.id)
        .bind(&item.id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    eventTransaction(
        transaction,
        session,
        Some(run),
        None,
        "extension.input.state",
        json!({"inputId":item.id,"state":"consumed","runId":run,"messageId":message.id}),
    )
    .await
}

pub(super) async fn withdrawPendingTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<()> {
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM sessionInputs WHERE sessionId=? AND state='pending' ORDER BY ordinal",
    )
    .bind(session)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    sqlx::query("UPDATE sessionInputs SET state='withdrawn' WHERE sessionId=? AND state='pending'")
        .bind(session)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    for id in ids {
        eventTransaction(
            transaction,
            session,
            None,
            None,
            "extension.input.state",
            json!({"inputId":id,"state":"withdrawn"}),
        )
        .await?;
    }
    Ok(())
}

impl StoreJournal {
    pub(super) async fn consumeNextInputs(&self, woke: bool) -> Result<()> {
        let away = self.store.computerAway(&self.sessionId).await?;
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let eligible:i64=sqlx::query_scalar("SELECT COUNT(*) FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.id=? AND r.state='running' AND s.state='active' AND json_extract(r.request,'$.workflow') IS NULL AND NOT EXISTS(SELECT 1 FROM inputQueueBlocks b WHERE b.sessionId=s.id)")
            .bind(&self.runId).fetch_one(&mut **transaction).await.map_err(database)?;
        if eligible == 0 {
            return Ok(());
        }
        let rows = sqlx::query(
            "SELECT i.*, json_extract(i.request,'$.priority') AS priority, ((i.authority IS r.authority OR
                (i.authority IS NULL AND json_extract(r.authority,'$.kind')='localOwner' AND s.principalId IS NULL))
                AND i.admittedAccess IS r.admittedAccess) AS sameAuthority
             FROM sessionInputs i JOIN sessions s ON s.id=i.sessionId
             JOIN runs r ON r.id=? AND r.sessionId=i.sessionId
             WHERE i.sessionId=? AND i.state='pending'
             AND NOT (? AND json_extract(i.request,'$.whenOnline') IS 1) ORDER BY i.ordinal",
        )
        .bind(&self.runId)
        .bind(&self.sessionId)
        .bind(away)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        // Keep an earlier input from another credential ahead of later inputs from this Run.
        if rows
            .iter()
            .any(|row| row.get::<&str, _>("priority") == "now")
        {
            return Ok(());
        }
        let items = rows
            .iter()
            .take_while(|row| row.get::<bool, _>("sameAuthority"))
            .map(inputRow)
            .collect::<Result<Vec<_>>>()?;
        for index in armillaryCore::inputs::selectBatch(&items, true, woke) {
            consumeInputTransaction(
                &mut transaction,
                &self.sessionId,
                &self.runId,
                &items[index],
            )
            .await?;
        }
        crate::agents::notifications::consume(
            &mut transaction,
            &self.sessionId,
            "run",
            &self.runId,
            None,
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
/// The fault for an input that arrives while its Session holds a full queue.
pub(crate) fn capacity() -> Fault {
    Fault::new(
        "input.capacity",
        format!(
            "Session already has {} pending inputs",
            crate::limits::SESSION_PENDING_INPUTS
        ),
    )
}
